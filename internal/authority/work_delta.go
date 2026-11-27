package authority

import (
	"context"
	"errors"
	"sync/atomic"

	"distributed_world_engine/internal/authoritykv"
)

const maxWorkMarkerChanges = 512

type workMarkerDelta struct {
	store    authoritykv.PrefixChangesStore
	attempts atomic.Uint64
	proved   atomic.Uint64
	fallback atomic.Uint64
}

type WorkMarkerDeltaStats struct {
	Attempts uint64
	Proved   uint64
	Fallback uint64
}

// EnablePrefixChanges selects the optional incremental reader before the
// WorkIndex is published to workers. It uses the existing V2 marker keys.
func (w *WorkIndex) EnablePrefixChanges() error {
	if !w.revisioned {
		return ErrWorkIndexRequired
	}
	backend, ok := w.store.kv.(authoritykv.PrefixChangesStore)
	if !ok {
		return ErrWorkIndexBackend
	}
	w.markerDelta = &workMarkerDelta{store: backend}
	return nil
}

func (w *WorkIndex) MarkerDeltaStats() WorkMarkerDeltaStats {
	if w.markerDelta == nil {
		return WorkMarkerDeltaStats{}
	}
	return WorkMarkerDeltaStats{
		Attempts: w.markerDelta.attempts.Load(),
		Proved:   w.markerDelta.proved.Load(),
		Fallback: w.markerDelta.fallback.Load(),
	}
}

func (w *WorkIndex) readMarkers(ctx context.Context, prefix string, old *workCache, full readMarkerSnapshot) ([]authoritykv.Value, int64, error) {
	delta := w.markerDelta
	if delta == nil || old == nil || old.markers == nil {
		return full(ctx, prefix)
	}
	delta.attempts.Add(1)
	changes, revision, total, complete, err := delta.store.ListPrefixChanges(ctx, prefix, old.revision, maxWorkMarkerChanges)
	if err != nil && !errors.Is(err, authoritykv.ErrReadLimit) && !errors.Is(err, authoritykv.ErrTransactionLimit) {
		return nil, 0, err
	}
	if err == nil {
		if revision < old.revision || validateMarkerChanges(prefix, old.revision, revision, total, changes) != nil {
			return nil, 0, ErrWorkIndexSchema
		}
		if complete {
			if values, proved := mergeWorkMarkerChanges(old.markers, changes, total); proved {
				delta.proved.Add(1)
				return values, revision, nil
			}
		}
	}
	delta.fallback.Add(1)
	values, refreshed, err := full(ctx, prefix)
	if err == nil && refreshed < max(old.revision, revision) {
		return nil, 0, ErrWorkIndexSchema
	}
	return values, refreshed, err
}

type readMarkerSnapshot func(context.Context, string) ([]authoritykv.Value, int64, error)

func validateMarkerChanges(prefix string, after, revision, total int64, changes []authoritykv.Value) error {
	if len(changes) > maxWorkMarkerChanges || total < int64(len(changes)) {
		return ErrWorkIndexSchema
	}
	previous := ""
	for _, row := range changes {
		_, valid := workMarkerID(prefix, row)
		if !valid || row.Key <= previous || row.Revision <= after || row.Revision > revision {
			return ErrWorkIndexSchema
		}
		previous = row.Key
	}
	return nil
}

// New or modified live keys all appear in changes. Without an explicit delete
// feed, merging them leaves a superset of the live keys. A matching count in
// the same snapshot proves that no deleted key remains in the superset.
func mergeWorkMarkerChanges(previous, changes []authoritykv.Value, total int64) ([]authoritykv.Value, bool) {
	if total < int64(len(previous)) || total > int64(len(previous)+len(changes)) {
		return nil, false
	}
	if len(changes) == 0 {
		return previous, true
	}
	merged := make([]authoritykv.Value, 0, int(total))
	i, j := 0, 0
	for i < len(previous) && j < len(changes) {
		old, change := previous[i], changes[j]
		switch {
		case old.Key < change.Key:
			merged = append(merged, old)
			i++
		case old.Key == change.Key:
			merged = append(merged, change)
			i++
			j++
		default:
			merged = append(merged, change)
			j++
		}
	}
	merged = append(merged, previous[i:]...)
	merged = append(merged, changes[j:]...)
	return merged, int64(len(merged)) == total
}
