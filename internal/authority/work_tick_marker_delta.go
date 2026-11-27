package authority

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/internal/authoritykv"
)

const maxFusedMarkerChanges = 512

func readFusedMarkerChanges(ctx context.Context, backend authoritykv.PrefixChangesExactStore, prefix string,
	prior *workCache, keys []string, stats *WorkTickSampleStats,
) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	stats.DeltaAttempted = true
	start := time.Now()
	changes, exact, revision, total, err := backend.ListChangesWithExact(ctx, prefix, prior.revision, maxFusedMarkerChanges, keys)
	stats.FusionRead += time.Since(start)
	switch {
	case errors.Is(err, authoritykv.ErrSnapshotCompacted):
		// An adapter that cannot serve this cursor can still serve a fresh
		// complete snapshot. No rows from the delta read survive fallback.
		stats.DeltaFallback = true
		return nil, nil, 0, nil
	case errors.Is(err, authoritykv.ErrReadLimit), errors.Is(err, authoritykv.ErrTransactionLimit):
		// The unfiltered mixed read is at least as large. Use the
		// ordinary paged range and bounded exact reads.
		stats.DeltaFallback = true
		return nil, nil, 0, err
	case err != nil:
		return nil, nil, 0, err
	}
	proofStart := time.Now()
	defer func() { stats.DecodeMerge += time.Since(proofStart) }()
	stats.DeltaRows = len(changes)
	if revision < prior.revision || len(changes) > maxFusedMarkerChanges || total < int64(len(changes)) {
		return nil, nil, 0, ErrWorkIndexSchema
	}
	previous := ""
	for _, row := range changes {
		if _, valid := workMarkerID(prefix, row); !valid || row.Key <= previous ||
			row.Revision <= prior.revision || row.Revision > revision {
			return nil, nil, 0, ErrWorkIndexSchema
		}
		previous = row.Key
	}
	if total > workTickMarkerPage {
		stats.DeltaFallback = true
		return nil, nil, revision, authoritykv.ErrReadLimit
	}
	if markers, proved := mergeWorkMarkerChanges(prior.markerValues, changes, total); proved {
		stats.DeltaProved = true
		return markers, exact, revision, nil
	}
	stats.DeltaFallback = true
	return nil, nil, revision, nil
}

// Cache a detached sorted slice. Every Data value has been validated against
// the immutable marker constant by the caller or delta decoder.
func rememberWorkMarkerValues(values []authoritykv.Value) ([]authoritykv.Value, error) {
	markers := make([]authoritykv.Value, len(values))
	for i, value := range values {
		value.Data = workIndexV1
		markers[i] = value
	}
	compare := func(a, b authoritykv.Value) int { return cmp.Compare(a.Key, b.Key) }
	if !slices.IsSortedFunc(markers, compare) {
		slices.SortFunc(markers, compare)
	}
	for i := 1; i < len(markers); i++ {
		if markers[i-1].Key == markers[i].Key {
			return nil, ErrWorkIndexSchema
		}
	}
	return markers, nil
}

// Every live key absent from the previous sample has a current modification
// revision after it. Merging the live changes yields a superset of current
// keys. Equal counts prove no deleted key remains after the merge.
func mergeWorkMarkerChanges(prior, changes []authoritykv.Value, total int64) ([]authoritykv.Value, bool) {
	if total < int64(len(prior)) || total > int64(len(prior)+len(changes)) {
		return nil, false
	}
	if len(changes) == 0 {
		return prior, true
	}
	merged := make([]authoritykv.Value, 0, total)
	i, j := 0, 0
	for i < len(prior) && j < len(changes) {
		old, change := prior[i], changes[j]
		if old.Key < change.Key {
			merged = append(merged, old)
			i++
			continue
		}
		if old.Key == change.Key {
			i++
		}
		change.Data = workIndexV1
		merged = append(merged, change)
		j++
	}
	merged = append(merged, prior[i:]...)
	for _, change := range changes[j:] {
		change.Data = workIndexV1
		merged = append(merged, change)
	}
	return merged, int64(len(merged)) == total
}
