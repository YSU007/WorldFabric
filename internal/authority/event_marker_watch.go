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

const (
	eventMarkerWatchRetry = 5 * time.Second

	// Fixed motion holds the motion lock throughout sampling. Bound Watch
	// overhead even when a replacement cursor needs to load its baseline.
	stickyMotionWatchSeedBudget = 15 * time.Millisecond
	stickyMotionWatchBudget     = 6 * time.Millisecond
)

var errEventMarkerWatchCluster = errors.New("event work watch cluster changed")

type eventMarkerWatchStore interface {
	authoritykv.PrefixWatcher
	authoritykv.SnapshotPager
	authoritykv.ProvenReadStore
}

type eventMarkerWatch struct {
	lifetime context.Context
	backend  eventMarkerWatchStore
	node     foundation.NodeID
	budget   time.Duration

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
	backend, supported := w.store.kv.(eventMarkerWatchStore)
	if !supported || !w.revisioned || budget <= 0 {
		return func() {}
	}
	lifetime, cancel := context.WithCancel(ctx)
	state := &eventMarkerWatch{lifetime: lifetime, backend: backend, node: node, budget: budget}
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
	return w.readWorkMarkerWatch(ctx, prefix, node, stats, false)
}

func (w *WorkIndex) readWorkMarkerWatch(ctx context.Context, prefix string, node foundation.NodeID, stats *WorkTickSampleStats,
	stickyMotion bool,
) (eventMarkerRead, error) {
	state := w.markerWatch.Load()
	if state == nil || state.node != node {
		return eventMarkerRead{}, nil
	}
	if stickyMotion {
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
	stats.MarkerWatchAttempts++
	started := time.Now()
	proofCtx := ctx
	if stickyMotion {
		budget := stickyMotionWatchBudget
		if state.stream == nil {
			budget = stickyMotionWatchSeedBudget
		}
		var cancel context.CancelFunc
		proofCtx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	snapshot, deletes, events, err := state.sample(proofCtx, prefix, []string{w.store.memberKey(node), w.store.topologyKey()})
	stats.MarkerRead += time.Since(started)
	if err != nil {
		state.close()
		state.retryAfter = time.Now().Add(eventMarkerWatchRetry)
		stats.MarkerWatchFallbacks++
		if errors.Is(err, errEventMarkerWatchCluster) || errors.Is(err, authoritykv.ErrWatchClusterMismatch) {
			state.clusterChanged = true
			return eventMarkerRead{}, errors.Join(ErrWorkIndexSchema, err)
		}
		return eventMarkerRead{}, ctx.Err()
	}
	stats.MarkerWatchProofs++
	stats.MarkerWatchEvents += events
	stats.MarkerWatchDeletes += deletes
	return snapshot, nil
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
	if control.Revision < watch.revision || control.Unchanged {
		return eventMarkerRead{}, 0, 0, ErrWorkIndexSchema
	}
	events, deletes := 0, 0
	if control.Revision > watch.revision {
		position := authoritykv.PrefixWatchPosition{ClusterID: watch.clusterID, Revision: control.Revision}
		changes, err := watch.stream.Through(deadline, position)
		if err != nil {
			return eventMarkerRead{}, 0, 0, err
		}
		rows, removed, err := applyWatchedMarkers(prefix, watch.rows, watch.revision, control.Revision, changes)
		if err != nil {
			return eventMarkerRead{}, 0, 0, err
		}
		// Through consumed these events. Advance this private cursor even if a
		// subsequent canonical read or Worker publication fails for this Tick.
		watch.revision, watch.rows = control.Revision, rows
		events, deletes = len(changes), removed
	}
	// A fresh linearizable read at the pinned baseline or accepted cursor
	// revision proves the same complete inventory without a new watch barrier.
	return eventMarkerRead{
		snapshot: authoritykv.PrefixChangesSnapshot{Revision: control.Revision, Exact: control.Values},
		rows:     watch.rows, minimum: control.Revision, proved: true,
	}, deletes, events, nil
}

func (watch *eventMarkerWatch) open(ctx context.Context, prefix string) error {
	var position authoritykv.PrefixWatchPosition
	rows := make([]eventWorkMarker, 0)
	var after string
	for {
		page, err := watch.backend.ReadSnapshotPage(ctx, prefix, after, position.Revision, workTickMarkerPage)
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
		if len(page.Values) > maxRetainedWorkMarkers-len(rows) {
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
		if len(rows) == maxRetainedWorkMarkers {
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

func applyWatchedMarkers(prefix string, prior []eventWorkMarker, after, through int64, events []authoritykv.PrefixWatchEvent) ([]eventWorkMarker, int, error) {
	if len(events) == 0 {
		return prior, 0, nil
	}
	updates := make(map[foundation.EntityID]eventWorkMarker, len(events))
	total, deletions := len(prior), 0
	for _, event := range events {
		value := event.Value
		if event.Deleted {
			if len(value.Data) != 0 {
				return nil, 0, ErrWorkIndexSchema
			}
			value.Data = workIndexV1 // Deletion frames contain only the key and revision.
		}
		marker, valid := decodeWorkMarker(prefix, value, through)
		if !valid || marker.revision <= after {
			return nil, 0, ErrWorkIndexSchema
		}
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
	if total > maxRetainedWorkMarkers {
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
