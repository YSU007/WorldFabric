package authority

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const (
	maxEventMarkerChanges = 512
	baseWorkMarkerRows    = 32_768
)

func (w *WorkIndex) markerRetentionRows() int {
	return max(baseWorkMarkerRows, w.cacheRows)
}

type eventWorkMarker struct {
	id       foundation.EntityID
	revision int64
}

type eventWorkMarkers struct {
	node      foundation.NodeID
	revision  int64
	clusterID uint64            // Only an identified sticky baseline carries a cluster identity.
	rows      []eventWorkMarker // nil means the complete set exceeded the retention budget
	coldAck   *stampedColdAck
}

type eventMarkerRead struct {
	snapshot      authoritykv.PrefixChangesSnapshot
	rows          []eventWorkMarker
	minimum       int64
	proved        bool
	rosterStamped bool
	rosterStamp   rosterStampRead
	guardValues   []authoritykv.Value
	coldAck       *stampedColdAck
	scratchFence  stampedColdScratchFence
}

func (r *eventMarkerRead) requireMinimum(minimum int64) error {
	if r.proved && r.snapshot.Revision < minimum {
		return ErrWorkIndexSchema
	}
	r.minimum = max(r.minimum, minimum)
	return nil
}

func takeMarkerGuards(snapshot *authoritykv.PrefixChangesSnapshot, keys []string) []authoritykv.Value {
	if len(keys) == 0 {
		return nil
	}
	var guards []authoritykv.Value
	ordinary := snapshot.Exact[:0]
	for _, row := range snapshot.Exact {
		if slices.Contains(keys, row.Key) {
			guards = append(guards, row)
		} else {
			ordinary = append(ordinary, row)
		}
	}
	snapshot.Exact = ordinary
	return guards
}

func (w *WorkIndex) readEventMarkerDelta(ctx context.Context, prefix string, node foundation.NodeID, stats *WorkTickSampleStats) (eventMarkerRead, error) {
	return w.readWorkMarkerDelta(ctx, prefix, node, w.eventMarkers.Load(), stats, true, nil, nil)
}

// Marker deltas only select physical control and work marker keys in compact mode.
func (w *WorkIndex) markerDeltaBackend() authoritykv.Store {
	if pages := w.store.motionPages; pages != nil {
		return pages.raw
	}
	return w.store.kv
}

func (w *WorkIndex) readWorkMarkerDelta(ctx context.Context, prefix string, node foundation.NodeID,
	base *eventWorkMarkers, stats *WorkTickSampleStats, eventDepartures bool, prefetch, guardKeys []string,
) (eventMarkerRead, error) {
	if base == nil || base.node != node {
		return eventMarkerRead{}, nil
	}
	result := eventMarkerRead{minimum: base.revision}
	backend, supported := w.markerDeltaBackend().(authoritykv.PrefixChangesStore)
	if base.rows == nil || !supported {
		return result, nil
	}
	stats.MarkerDeltaAttempts++
	keys := []string{w.store.memberKey(node), w.store.topologyKey()}
	var probes []eventDepartureProbe
	if eventDepartures {
		hints := &w.departureHints
		if base.clusterID != 0 {
			hints = &w.stickyDepartures
		}
		probes = w.takeMarkerDepartureProbes(base, hints)
	}
	for _, probe := range probes {
		keys = append(keys, probe.key)
	}
	stats.MarkerDepartureChecks += len(probes)
	if len(prefetch) != 0 {
		keys = append(keys, prefetch...)
		stats.MarkerPrefetchAttempts++
		stats.MarkerPrefetchRequested += len(prefetch)
	}
	// Prefer departure witnesses when a large move consumes the optional
	// exact-read budget. Never drop membership or topology from the read.
	if len(keys)+len(guardKeys) > authoritykv.MaxReadBatch-2 {
		guardKeys = nil
	}
	if len(guardKeys) != 0 {
		stats.CompactGuardReuseAttempts++
		keys = append(keys, guardKeys...)
	}
	started := time.Now()
	snapshot, err := backend.ListPrefixChanges(ctx, prefix, base.revision, maxEventMarkerChanges, keys)
	stats.MarkerRead += time.Since(started)
	guardValues := takeMarkerGuards(&snapshot, guardKeys)
	result, err = w.validateWorkMarkerDelta(prefix, base, snapshot, probes, keys[:2], stats, err)
	if result.proved {
		result.guardValues = guardValues
	}
	return result, err
}

func (w *WorkIndex) validateWorkMarkerDelta(prefix string, base *eventWorkMarkers,
	snapshot authoritykv.PrefixChangesSnapshot, probes []eventDepartureProbe, controls []string,
	stats *WorkTickSampleStats, err error,
) (eventMarkerRead, error) {
	result := eventMarkerRead{minimum: max(base.revision, snapshot.Revision)}
	if base.clusterID != 0 && errors.Is(err, authoritykv.ErrClusterChanged) {
		return result, w.stickyLineage.reject()
	}
	if base.clusterID != 0 && (err == nil || snapshot.ClusterID != 0) {
		if err := w.stickyLineage.check(snapshot.ClusterID); err != nil {
			return result, err
		}
		if snapshot.ClusterID != base.clusterID {
			return result, w.stickyLineage.reject()
		}
	}
	if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) ||
		errors.Is(err, authoritykv.ErrSnapshotCompacted) {
		stats.MarkerDeltaFallbacks++
		return result, nil
	}
	if err != nil {
		return result, err
	}
	started := time.Now()
	defer func() { stats.DecodeMerge += time.Since(started) }()
	stats.MarkerDeltaRows += len(snapshot.Changes)
	if snapshot.Revision < base.revision || len(snapshot.Changes) > maxEventMarkerChanges ||
		snapshot.Total < int64(len(snapshot.Changes)) {
		return result, ErrWorkIndexSchema
	}
	changes := make([]eventWorkMarker, 0, len(snapshot.Changes))
	for _, value := range snapshot.Changes {
		marker, ok := decodeWorkMarker(prefix, value, snapshot.Revision)
		if !ok || marker.revision <= base.revision {
			return result, ErrWorkIndexSchema
		}
		changes = append(changes, marker)
	}
	// Durable keys use variable-width hexadecimal suffixes. The backend's
	// byte order is different from the numeric order needed by the union.
	slices.SortFunc(changes, func(a, b eventWorkMarker) int { return cmp.Compare(a.id, b.id) })
	for i := 1; i < len(changes); i++ {
		if changes[i].id == changes[i-1].id {
			return result, ErrWorkIndexSchema
		}
	}
	if snapshot.Total > int64(w.markerRetentionRows()) {
		stats.MarkerDeltaFallbacks++
		return result, nil
	}
	prior := base.rows
	if len(probes) != 0 {
		var removed int
		prior, snapshot.Exact, removed, err = proveEventMarkerDepartures(prefix, base, changes, snapshot, probes, controls)
		if err != nil {
			return result, err
		}
		stats.MarkerDeparturesProvedAbsent += removed
	}
	rows, proved := unionWorkMarkers(prior, changes, snapshot.Total)
	if !proved {
		stats.MarkerDeltaFallbacks++
		return result, nil
	}
	stats.MarkerDeltaProofs++
	result.snapshot, result.rows, result.proved = snapshot, rows, true
	return result, nil
}

// Every live marker absent from the prior complete set appears in changes.
// The union is a superset of the current set. The live count proves equality
// or forces a full refresh, including a simultaneous delete and insert.
func unionWorkMarkers(prior, changes []eventWorkMarker, total int64) ([]eventWorkMarker, bool) {
	if total < int64(len(prior)) || total > int64(len(prior)+len(changes)) {
		return nil, false
	}
	if len(changes) == 0 {
		return prior, true
	}
	result := make([]eventWorkMarker, 0, total)
	i, j := 0, 0
	for i < len(prior) && j < len(changes) {
		old, changed := prior[i], changes[j]
		switch {
		case old.id < changed.id:
			result = append(result, old)
			i++
		case old.id == changed.id:
			result = append(result, changed)
			i++
			j++
		default:
			result = append(result, changed)
			j++
		}
	}
	result = append(result, prior[i:]...)
	result = append(result, changes[j:]...)
	return result, int64(len(result)) == total
}

func publishWorkMarkers(cache *atomic.Pointer[eventWorkMarkers], next *eventWorkMarkers) {
	for {
		old := cache.Load()
		if old != nil && old.revision >= next.revision {
			return
		}
		if cache.CompareAndSwap(old, next) {
			return
		}
	}
}
