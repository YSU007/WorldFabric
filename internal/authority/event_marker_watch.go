package authority

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const eventMarkerWatchRetry = 5 * time.Second

var errEventMarkerWatchCluster = errors.New("event work watch cluster changed")

type markerWatchStore interface {
	authoritykv.PrefixWatcher
	authoritykv.ProvenReadStore
}

type eventMarkerWatch struct {
	lifetime     context.Context
	backend      markerWatchStore
	node         foundation.NodeID
	budget       time.Duration
	rosterFloor  bool
	retainedRows int

	mu             sync.Mutex
	clusterID      uint64
	clusterChanged bool
	revision       int64
	rows           []eventWorkMarker
	stream         authoritykv.PrefixWatch
	retryAfter     time.Time
}

// StartEventMarkerWatch enables a Worker-owned cursor until the returned stop
// function runs. Unsupported stores keep the existing delta sampling path.
func (w *WorkIndex) StartEventMarkerWatch(ctx context.Context, node foundation.NodeID, budget time.Duration) func() {
	if _, supported := w.store.kv.(authoritykv.SnapshotPager); !supported {
		return func() {}
	}
	return w.startMarkerWatch(ctx, w.store.kv, node, budget, false)
}

// StartStickyMarkerWatch uses the physical marker store, including when a
// compact motion layout wraps canonical record access.
func (w *WorkIndex) StartStickyMarkerWatch(ctx context.Context, node foundation.NodeID, budget time.Duration) func() {
	return w.startMarkerWatch(ctx, w.markerDeltaBackend(), node, budget, false)
}

// StartStickyMarkerWatchWithRosterFloor can anchor the persistent watch at
// the same exact snapshot used by a roster stamp miss.
func (w *WorkIndex) StartStickyMarkerWatchWithRosterFloor(ctx context.Context, node foundation.NodeID, budget time.Duration) func() {
	return w.startMarkerWatch(ctx, w.markerDeltaBackend(), node, budget, w.store.stickyMotionRosterStamp)
}

func (w *WorkIndex) startMarkerWatch(ctx context.Context, store authoritykv.Store, node foundation.NodeID,
	budget time.Duration, rosterFloor bool,
) func() {
	backend, supported := store.(markerWatchStore)
	if !supported || !w.revisioned || budget <= 0 {
		return func() {}
	}
	lifetime, cancel := context.WithCancel(ctx)
	state := &eventMarkerWatch{
		lifetime: lifetime, backend: backend, node: node, budget: budget,
		rosterFloor: rosterFloor, retainedRows: w.markerRetentionRows(),
	}
	if !w.markerWatch.CompareAndSwap(nil, state) {
		cancel()
		return func() {}
	}
	return func() {
		w.markerWatch.CompareAndSwap(state, nil)
		cancel()
		state.mu.Lock()
		defer state.mu.Unlock()
		state.close()
	}
}

func (w *WorkIndex) readEventMarkerWatch(ctx context.Context, prefix string, node foundation.NodeID, stats *WorkTickSampleStats) (eventMarkerRead, error) {
	return w.readMarkerWatch(ctx, prefix, node, nil, nil, eventMarkerRead{}, stats)
}

func (w *WorkIndex) readStickyMarkerWatch(ctx context.Context, prefix string, base *eventWorkMarkers,
	guardKeys []string, stampMiss eventMarkerRead, stats *WorkTickSampleStats,
) (eventMarkerRead, error) {
	if base == nil {
		return eventMarkerRead{}, nil
	}
	return w.readMarkerWatch(ctx, prefix, base.node, base, guardKeys, stampMiss, stats)
}

func (w *WorkIndex) readMarkerWatch(ctx context.Context, prefix string, node foundation.NodeID, base *eventWorkMarkers,
	guardKeys []string, stampMiss eventMarkerRead, stats *WorkTickSampleStats,
) (eventMarkerRead, error) {
	state := w.markerWatch.Load()
	if state == nil || state.node != node {
		return eventMarkerRead{}, nil
	}
	if base != nil {
		if !state.mu.TryLock() {
			return eventMarkerRead{}, nil
		}
	} else {
		state.mu.Lock()
	}
	defer state.mu.Unlock()
	if state.clusterChanged {
		return eventMarkerRead{}, errors.Join(ErrWorkIndexSchema, errEventMarkerWatchCluster)
	}
	if state.lifetime.Err() != nil || time.Now().Before(state.retryAfter) {
		return eventMarkerRead{}, nil
	}
	if base != nil && base.rows == nil {
		state.close()
		return eventMarkerRead{minimum: base.revision}, nil
	}
	anchor := stampMiss.snapshot
	useFloor := state.rosterFloor && base != nil && !stampMiss.proved && anchor.Revision > 0
	if useFloor {
		if anchor.ClusterID != base.clusterID || (state.clusterID != 0 && anchor.ClusterID != state.clusterID) {
			return eventMarkerRead{}, w.stickyLineage.reject()
		}
		if anchor.Revision < base.revision {
			return eventMarkerRead{}, ErrWorkIndexSchema
		}
		stats.MarkerWatchFloorAttempts++
		if state.revision > anchor.Revision {
			// A concurrent sample already consumed this earlier position.
			// Keep the stream and require at least its current horizon.
			stats.MarkerWatchFloorAhead++
			return eventMarkerRead{minimum: state.revision}, nil
		}
		if state.stream != nil && state.revision < base.revision {
			stats.MarkerWatchFloorRetained++
		}
	}
	stats.MarkerWatchAttempts++
	started := time.Now()
	var snapshot eventMarkerRead
	var deletes, events int
	var err error
	if base != nil && (state.stream == nil || (!useFloor && state.revision < base.revision)) {
		err = state.seed(ctx, prefix, base)
	}
	snapshotSeed := base == nil && state.stream == nil
	if err == nil {
		if useFloor {
			deadline, cancel := context.WithTimeout(ctx, state.budget)
			snapshot, deletes, events, err = state.sampleThrough(deadline, prefix, anchor)
			cancel()
		} else {
			keys := append([]string{w.store.memberKey(node), w.store.topologyKey()}, guardKeys...)
			snapshot, deletes, events, err = state.sample(ctx, prefix, keys)
		}
	}
	stats.MarkerRead += time.Since(started)
	if err != nil {
		state.close()
		state.retryAfter = time.Now().Add(eventMarkerWatchRetry)
		stats.MarkerWatchFallbacks++
		if useFloor {
			stats.MarkerWatchFloorFallbacks++
		}
		if errors.Is(err, errEventMarkerWatchCluster) || errors.Is(err, authoritykv.ErrWatchClusterMismatch) {
			state.clusterChanged = true
			if base != nil {
				return eventMarkerRead{}, w.stickyLineage.reject()
			}
			return eventMarkerRead{}, errors.Join(ErrWorkIndexSchema, err)
		}
		return snapshot, ctx.Err()
	}
	if base != nil {
		if err := w.stickyLineage.check(snapshot.snapshot.ClusterID); err != nil {
			return eventMarkerRead{}, err
		}
	}
	if len(guardKeys) != 0 {
		stats.CompactGuardReuseAttempts++
		if useFloor {
			snapshot.guardValues = stampMiss.guardValues
		} else {
			snapshot.guardValues = takeMarkerGuards(&snapshot.snapshot, guardKeys)
		}
	}
	if useFloor {
		stats.MarkerWatchFloorProofs++
	}
	stats.MarkerWatchProofs++
	if snapshotSeed {
		stats.MarkerWatchSnapshotSeeds++
	}
	stats.MarkerWatchEvents += events
	stats.MarkerWatchDeletes += deletes
	return snapshot, nil
}

func (watch *eventMarkerWatch) seed(ctx context.Context, prefix string, base *eventWorkMarkers) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if base.clusterID == 0 || base.revision <= 0 || len(base.rows) > watch.retainedRows {
		return ErrWorkIndexSchema
	}
	if watch.clusterID != 0 && watch.clusterID != base.clusterID {
		return errEventMarkerWatchCluster
	}
	watch.close()
	position := authoritykv.PrefixWatchPosition{ClusterID: base.clusterID, Revision: base.revision}
	stream, err := watch.backend.OpenPrefixWatch(watch.lifetime, prefix, position)
	if err != nil {
		return err
	}
	watch.stream, watch.clusterID, watch.revision, watch.rows = stream, position.ClusterID, position.Revision, base.rows
	return nil
}

func (watch *eventMarkerWatch) close() {
	if watch.stream != nil {
		_ = watch.stream.Close()
		watch.stream = nil
	}
	watch.revision = 0
	watch.rows = nil
}

func (watch *eventMarkerWatch) sample(ctx context.Context, prefix string, controls []string) (eventMarkerRead, int, int, error) {
	if watch.stream == nil {
		if err := watch.open(ctx, prefix); err != nil {
			return eventMarkerRead{}, 0, 0, err
		}
	}
	deadline, cancel := context.WithTimeout(ctx, watch.budget)
	defer cancel()
	control, err := watch.backend.ReadProven(deadline, controls, authoritykv.ReadProof{})
	if err != nil {
		return eventMarkerRead{}, 0, 0, err
	}
	if control.Proof.ClusterID != watch.clusterID {
		return eventMarkerRead{}, 0, 0, errEventMarkerWatchCluster
	}
	if control.Unchanged {
		return eventMarkerRead{}, 0, 0, ErrWorkIndexSchema
	}
	return watch.sampleThrough(deadline, prefix, authoritykv.PrefixChangesSnapshot{
		Revision: control.Revision, ClusterID: control.Proof.ClusterID, Exact: control.Values,
	})
}

func (watch *eventMarkerWatch) sampleThrough(ctx context.Context, prefix string, snapshot authoritykv.PrefixChangesSnapshot) (eventMarkerRead, int, int, error) {
	if snapshot.ClusterID != watch.clusterID {
		return eventMarkerRead{}, 0, 0, errEventMarkerWatchCluster
	}
	revision := snapshot.Revision
	if revision < watch.revision {
		return eventMarkerRead{}, 0, 0, ErrWorkIndexSchema
	}
	minimum := eventMarkerRead{minimum: revision}
	events, deletes := 0, 0
	if revision > watch.revision {
		position := authoritykv.PrefixWatchPosition{ClusterID: watch.clusterID, Revision: revision}
		changes, err := watch.stream.Through(ctx, position)
		if err != nil {
			return minimum, 0, 0, err
		}
		rows, removed, err := applyWatchedMarkers(prefix, watch.rows, watch.revision, revision, changes, watch.retainedRows)
		if err != nil {
			return minimum, 0, 0, err
		}
		// Through consumed these events. Advance this private cursor even if a
		// subsequent canonical read or Worker publication fails for this Tick.
		watch.revision, watch.rows = revision, rows
		events, deletes = len(changes), removed
	}
	// A fresh linearizable read at the pinned baseline or accepted cursor
	// revision proves the same complete inventory without a new watch barrier.
	return eventMarkerRead{
		snapshot: snapshot,
		rows:     watch.rows, minimum: revision, proved: true,
	}, deletes, events, nil
}

func (watch *eventMarkerWatch) open(ctx context.Context, prefix string) error {
	pager, supported := watch.backend.(authoritykv.SnapshotPager)
	if !supported {
		return ErrWorkIndexBackend
	}
	var position authoritykv.PrefixWatchPosition
	rows := make([]eventWorkMarker, 0)
	var after string
	for {
		page, err := pager.ReadSnapshotPage(ctx, prefix, after, position.Revision, workTickMarkerPage)
		if err != nil {
			return err
		}
		if page.ClusterID == 0 || page.Revision <= 0 {
			return ErrWorkIndexBackend
		}
		if watch.clusterID != 0 && watch.clusterID != page.ClusterID {
			return errEventMarkerWatchCluster
		}
		if position.Revision == 0 {
			position = authoritykv.PrefixWatchPosition{ClusterID: page.ClusterID, Revision: page.Revision}
		}
		if page.ClusterID != position.ClusterID {
			return errEventMarkerWatchCluster
		}
		if page.Revision != position.Revision || len(page.Values) > workTickMarkerPage || (page.More && len(page.Values) == 0) {
			return ErrWorkIndexSchema
		}
		if len(page.Values) > watch.retainedRows-len(rows) {
			return authoritykv.ErrReadLimit
		}
		for _, value := range page.Values {
			row, valid := decodeWorkMarker(prefix, value, position.Revision)
			if !valid || value.Key <= after {
				return ErrWorkIndexSchema
			}
			rows = append(rows, row)
			after = value.Key
		}
		if !page.More {
			break
		}
		if len(rows) == watch.retainedRows {
			return authoritykv.ErrReadLimit
		}
	}
	slices.SortFunc(rows, func(a, b eventWorkMarker) int { return cmp.Compare(a.id, b.id) })
	stream, err := watch.backend.OpenPrefixWatch(watch.lifetime, prefix, position)
	if err != nil {
		return err
	}
	watch.stream, watch.clusterID, watch.revision, watch.rows = stream, position.ClusterID, position.Revision, rows
	return nil
}

func applyWatchedMarkers(prefix string, prior []eventWorkMarker, after, through int64, events []authoritykv.PrefixWatchEvent, retainedRows int) ([]eventWorkMarker, int, error) {
	if len(events) == 0 {
		return prior, 0, nil
	}
	updates := make(map[foundation.EntityID]eventWorkMarker, len(events))
	total, deletions := len(prior), 0
	last := after
	for _, event := range events {
		value := event.Value
		if event.Deleted {
			if len(value.Data) != 0 {
				return nil, 0, ErrWorkIndexSchema
			}
			value.Data = workIndexV1 // Deletion frames contain only the key and revision.
		}
		marker, valid := decodeWorkMarker(prefix, value, through)
		if !valid || marker.revision <= after || marker.revision < last {
			return nil, 0, ErrWorkIndexSchema
		}
		last = marker.revision
		before, changed := updates[marker.id]
		present := before.revision > 0
		if !changed {
			_, present = slices.BinarySearchFunc(prior, marker.id, func(row eventWorkMarker, id foundation.EntityID) int {
				return cmp.Compare(row.id, id)
			})
		}
		if event.Deleted {
			if !present {
				return nil, 0, ErrWorkIndexSchema
			}
			total--
			deletions++
			marker.revision = 0
		} else if !present {
			total++
		}
		updates[marker.id] = marker
	}
	if total > retainedRows {
		return nil, 0, authoritykv.ErrReadLimit
	}
	changes := make([]eventWorkMarker, 0, len(updates))
	for _, row := range updates {
		if row.revision > 0 {
			changes = append(changes, row)
		}
	}
	slices.SortFunc(changes, func(a, b eventWorkMarker) int { return cmp.Compare(a.id, b.id) })
	kept := prior
	if deletions != 0 {
		kept = make([]eventWorkMarker, 0, len(prior))
		for _, row := range prior {
			if updated, found := updates[row.id]; !found || updated.revision > 0 {
				kept = append(kept, row)
			}
		}
	}
	rows, complete := unionWorkMarkers(kept, changes, int64(total))
	if !complete {
		return nil, 0, ErrWorkIndexSchema
	}
	return rows, deletions, nil
}
