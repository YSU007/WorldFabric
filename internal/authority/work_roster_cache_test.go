package authority

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestWorkRosterStampKeepsStationaryCacheImmutableOnAdmission(t *testing.T) {
	store, index, _, actor, _ := rosterStampFixture(t)
	first := createRosterCacheRow(t, store, actor, "first")
	readRosterCache(t, index, actor)
	member := mesh.Member{Node: actor.Node, Cell: "west", Incarnation: actor.Incarnation}
	worker, _, _, err := index.ListForCompactMotionWorkerTick(context.Background(), member, true)
	if err != nil || len(worker.Records) != 1 || worker.Records[0].State.Components != nil {
		t.Fatalf("could not retain the earlier cold projection: %v", err)
	}
	old := index.cached.Load()
	late := createRosterCacheRow(t, store, actor, "late")
	readRosterCache(t, index, actor)
	baseline := index.stickyMarkers.Load()
	// Reproduce the interval when a sampler has captured the old cache
	// independently of the separately published marker baseline.
	index.cached.Store(old)
	result, proof, stats := readRosterCache(t, index, actor)
	current := index.cached.Load()
	if stats.MarkerRosterStampProofs != 1 || stats.CanonicalRequests != 1 || !slices.Equal(result.Indexed,
		[]foundation.EntityID{first.Authority.Entity, late.Authority.Entity}) || current.rowsShared ||
		len(old.rows) != 1 || len(current.rows) != 2 || proof.compactGuardSample.cache != current ||
		current.rows[late.Authority.Entity].marker != baseline.rows[1].revision {
		t.Fatalf("admission did not copy on write with the exact marker revision: %+v", stats)
	}
	oldBytes := old.bytes
	if current.bytes != oldBytes+current.rows[late.Authority.Entity].size {
		t.Fatalf("admission counted bytes incorrectly: old=%d current=%d", oldBytes, current.bytes)
	}
	result.Records[0].State.Components["public"].Data[0] = 'X'
	delete(result.Records[1].State.Components, "public")
	result.Indexed[0] = 0
	view, err := worker.PublicViewAt(0)
	if err != nil || string(view.Components["public"]) != "first" {
		t.Fatalf("earlier projection lost its original value: %+v %v", view, err)
	}
	view.Components["public"][0] = 'X'
	unchanged, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerRosterStampProofs != 1 || stats.CanonicalRequests != 0 || !index.cached.Load().rowsShared ||
		index.cached.Load().bytes != current.bytes || !slices.Equal(unchanged.Indexed, []foundation.EntityID{first.Authority.Entity, late.Authority.Entity}) ||
		string(unchanged.Records[0].State.Components["public"].Data) != "first" || string(unchanged.Records[1].State.Components["public"].Data) != "late" {
		t.Fatalf("snapshot mutation escaped to the shared cache or stamp baseline: records=%+v stats=%+v", unchanged.Records, stats)
	}
}

func TestWorkRosterStampCacheRejectsSameEntityMarkerABA(t *testing.T) {
	ctx := context.Background()
	store, index, _, actor, _ := rosterStampFixture(t)
	first := createRosterCacheRow(t, store, actor, "before")
	record := createRosterCacheRow(t, store, actor, "another")
	readRosterCache(t, index, actor)
	old := index.cached.Load()
	state, err := entity.Restore(first.State)
	if err != nil {
		t.Fatal(err)
	}
	for _, changes := range [][]entity.Command{
		{{Target: first.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1}}},
		{{Target: first.Authority.Entity, Kind: entity.SetComponent, Key: "public", Component: entity.Component{Public: true, Data: []byte("after")}},
			{Target: first.Authority.Entity, Kind: entity.SetVelocity}},
	} {
		for _, command := range changes {
			if err := state.Apply(command); err != nil {
				t.Fatal(err)
			}
		}
		first, err = store.Commit(ctx, actor, first, Update{State: state.Snapshot()})
		if err != nil {
			t.Fatal(err)
		}
	}
	readRosterCache(t, index, actor)
	index.cached.Store(old)
	rows, _, stats := readRosterCache(t, index, actor)
	current := index.cached.Load()
	if stats.MarkerRosterStampProofs != 1 || stats.CanonicalRequests != 1 || current.rowsShared ||
		len(current.rows) != 2 || current.rows[first.Authority.Entity].marker != first.Revision ||
		current.rows[record.Authority.Entity].marker != record.Revision ||
		string(rows.Records[0].State.Components["public"].Data) != "after" ||
		string(old.rows[first.Authority.Entity].record.State.Components["public"].Data) != "before" {
		t.Fatalf("same ID and roster size bypassed marker validation: rows=%+v stats=%+v", rows.Records, stats)
	}
}

func TestWorkRosterStampConcurrentSamplesKeepNewestCache(t *testing.T) {
	t.Run("monolith", func(t *testing.T) { testWorkRosterStampConcurrentSamples(t, false) })
	t.Run("sharded", func(t *testing.T) { testWorkRosterStampConcurrentSamples(t, true) })
}

func testWorkRosterStampConcurrentSamples(t *testing.T, sharded bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backend := &rosterCacheSnapshotPause{
		rosterStampTestBackend: &rosterStampTestBackend{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}},
		captured:               make(chan int64, 1), resume: make(chan struct{}),
	}
	store, index, actor, _ := openRosterStampFixture(t, backend)
	if sharded {
		index.EnableShardedColdRoster()
	}
	createRosterCacheRow(t, store, actor, "unchanged")
	readRosterCache(t, index, actor)
	if sharded {
		readRosterCache(t, index, actor)
	}
	previous := index.cached.Load()
	advance := func(name string) {
		t.Helper()
		ok, _, err := backend.Memory.TransactRevision(ctx, nil, []authoritykv.Write{{Key: name, Data: []byte{1}}})
		if !ok || err != nil {
			t.Fatalf("advance storage revision: %t %v", ok, err)
		}
	}
	advance("advance-first-read")
	backend.armed.Store(true)
	type response struct {
		work  WorkSnapshot
		proof *WorkTickTopology
		stats WorkTickSampleStats
		err   error
	}
	olderDone := make(chan response, 1)
	go func() {
		work, proof, stats, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
		olderDone <- response{work: work, proof: proof, stats: stats, err: err}
	}()
	var olderRevision int64
	select {
	case olderRevision = <-backend.captured:
	case <-ctx.Done():
		t.Fatal("did not capture the first stamped revision")
	}
	advance("advance-second-read")
	newer, newerProof, stats := readRosterCache(t, index, actor)
	newest := index.cached.Load()
	newestMarkers := index.stickyMarkers.Load()
	close(backend.resume)
	older := <-olderDone
	if older.err != nil || older.proof == nil || older.work.Revision != olderRevision || previous.revision >= olderRevision ||
		newer.Revision <= olderRevision || older.stats.MarkerRosterStampProofs != 1 || stats.MarkerRosterStampProofs != 1 ||
		newest == older.proof.compactGuardSample.cache ||
		newerProof.compactGuardSample.cache != newest {
		t.Fatalf("samples lost row sharing or independent revision wrappers: older=%+v newer=%+v", older.stats, stats)
	}
	if sharded {
		if stats.MarkerRosterColdShardsShared != 1 || older.stats.MarkerRosterColdShardsShared != 1 {
			t.Fatalf("overlapping samples lost immutable buckets: older=%+v newer=%+v", older.stats, stats)
		}
	} else if !newest.rowsShared || !older.proof.compactGuardSample.cache.rowsShared {
		t.Fatal("overlapping samples lost their shared monolith")
	}
	// A late writer acknowledgment must still compare the whole cache.
	older.proof.compactGuardSample.rebase(newer.Revision+1, nil, nil)
	if index.cached.Load() != newest || index.stickyMarkers.Load() != newestMarkers || newest.revision != newer.Revision || newestMarkers.revision != newer.Revision {
		t.Fatal("late sample or acknowledgment regressed the current cache")
	}
}

func TestWorkRosterSharedRowsRejectInsertionWithoutCloningOutsideBudget(t *testing.T) {
	for _, limit := range []struct{ rows, bytes int }{
		{rows: 1, bytes: 1},
		{rows: 2, bytes: baseWorkCacheBytes},
	} {
		old := &workCache{rowLimit: limit.rows}
		if !old.remember(1, cachedWorkRow{size: limit.bytes}) {
			t.Fatal("failed to seed retention limits")
		}
		next := &workCache{rowLimit: old.rowLimit}
		next.shareRows(old)
		if next.remember(2, cachedWorkRow{size: 1}) || !next.rowsShared || len(next.rows) != 1 || next.bytes != old.bytes {
			t.Fatal("a rejected admission cloned shared rows or exceeded a retention limit")
		}
	}
}

type rosterCacheSnapshotPause struct {
	*rosterStampTestBackend
	armed    atomic.Bool
	captured chan int64
	resume   chan struct{}
}

func (b *rosterCacheSnapshotPause) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	snapshot, err := b.rosterStampTestBackend.GetManyWithIdentity(ctx, keys)
	if err == nil && b.armed.CompareAndSwap(true, false) {
		b.captured <- snapshot.Revision
		select {
		case <-b.resume:
		case <-ctx.Done():
			return authoritykv.IdentifiedSnapshot{}, ctx.Err()
		}
	}
	return snapshot, err
}

func createRosterCacheRow(t *testing.T, store *Store, actor mesh.Identity, name string) Record {
	t.Helper()
	row, err := store.Create(context.Background(), actor, entity.Spec{Kind: "city", Position: foundation.Vec2{X: 3},
		Components: map[string]entity.Component{"public": {Public: true, Data: []byte(name)}}})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func readRosterCache(t *testing.T, index *WorkIndex, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats) {
	t.Helper()
	rows, proof, stats, err := index.ListForCompactMotionGuardReuseWithRebase(context.Background(), actor)
	if err != nil || proof == nil {
		t.Fatalf("stamped roster sample: %v", err)
	}
	return rows, proof, stats
}
