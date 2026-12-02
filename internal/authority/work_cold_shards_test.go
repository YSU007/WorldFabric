package authority

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestColdRosterShardsKeepProofAndSnapshotsOnPartialReuse(t *testing.T) {
	ctx := context.Background()
	store, index, _, actor, _ := rosterStampFixture(t)
	index.EnableShardedColdRoster()
	first := createRosterCacheRow(t, store, actor, "before")
	other := createRosterCacheRow(t, store, actor, "other")
	createInShard := func(after, with foundation.EntityID, name string) Record {
		t.Helper()
		id := after + 1
		for coldWorkShard(id) != coldWorkShard(with) {
			id++
		}
		if _, err := store.RaiseEntityIDFloor(ctx, id-1); err != nil {
			t.Fatal(err)
		}
		row := createRosterCacheRow(t, store, actor, name)
		if row.Authority.Entity != id {
			t.Fatalf("expected an entity in a chosen bucket, got %d", row.Authority.Entity)
		}
		return row
	}
	keeper := createInShard(other.Authority.Entity, first.Authority.Entity, "keeper")
	// An unproved cold start must take the ordinary full path.
	_, _, full := readRosterCache(t, index, actor)
	if full.MarkerRosterColdSharded {
		t.Fatal("a full fallback installed a sharded cache without a complete proof")
	}
	readRosterCache(t, index, actor)
	member := mesh.Member{Node: actor.Node, Cell: "west", Incarnation: actor.Incarnation}
	projectionCache := index.cached.Load()
	worker, _, warm, err := index.ListForCompactMotionWorkerTick(ctx, member, true)
	old := index.cached.Load()
	if err != nil || old.shards == nil || worker.coldShards != projectionCache.shards || !warm.MarkerRosterColdSharded || warm.MarkerRosterColdShardsShared != 2 {
		t.Fatalf("proved scalar snapshot did not retain its private cache: %+v %v", warm, err)
	}
	state, err := entity.Restore(first.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: first.Authority.Entity, Kind: entity.SetComponent, Key: "public",
		Component: entity.Component{Public: true, Data: []byte("after")}}); err != nil {
		t.Fatal(err)
	}
	first, err = store.Commit(ctx, actor, first, Update{State: state.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	late := createInShard(keeper.Authority.Entity, other.Authority.Entity, "late")
	_, _, fallback := readRosterCache(t, index, actor)
	if fallback.MarkerRosterStampMisses != 1 || fallback.MarkerRosterColdShardsShared != 0 {
		t.Fatalf("a stamp miss did not use its own proof path: %+v", fallback)
	}
	// The marker baseline was published separately while this sampler had
	// captured the old cache. Its stamp proves the roster, not old row contents.
	index.cached.Store(old)
	current, proof, stats := readRosterCache(t, index, actor)
	cache := index.cached.Load()
	updated, found := cache.row(first.Authority.Entity)
	admitted, added := cache.row(late.Authority.Entity)
	encodedBytes := 0
	for _, id := range current.Indexed {
		cached, _ := cache.row(id)
		encodedBytes += cached.size
	}
	if !slices.Equal(current.Indexed, []foundation.EntityID{first.Authority.Entity, other.Authority.Entity, keeper.Authority.Entity, late.Authority.Entity}) ||
		!found || !added || updated.marker != first.Revision || admitted.marker != late.Revision || cache.rowCount() != 4 ||
		stats.MarkerRosterStampProofs != 1 || stats.MarkerRosterColdShardsShared != 1 || stats.MarkerRosterColdShardRowsCopied != 2 ||
		proof.compactGuardSample.cache != cache || cache.bytes != encodedBytes || cache.bytes <= 0 || cache.bytes > baseWorkCacheBytes ||
		stats.MarkerRosterColdCachedRows != cache.rowCount() || stats.MarkerRosterColdCachedBytes != cache.bytes ||
		string(current.Records[0].State.Components["public"].Data) != "after" {
		t.Fatalf("partial COW failed to preserve ordered exact results or cache accounting: %+v", stats)
	}
	if _, leaked := old.row(late.Authority.Entity); leaked || old.rowCount() != 3 {
		t.Fatal("admission mutated a shared bucket in an older snapshot")
	}
	current.Records[0].State.Components["public"].Data[0] = 'X'
	view, err := worker.PublicViewAt(0)
	if err != nil || string(view.Components["public"]) != "before" {
		t.Fatalf("scalar snapshot lost its old detached public component: %+v %v", view, err)
	}
	view.Components["public"][0] = 'X'
	older, err := worker.PublicViewAt(0)
	olderRecord, _ := old.row(first.Authority.Entity)
	if err != nil || string(older.Components["public"]) != "before" ||
		string(olderRecord.record.State.Components["public"].Data) != "before" ||
		string(updated.record.State.Components["public"].Data) != "after" {
		t.Fatal("public/canonical snapshot output mutated an internal cache")
	}
}

func TestColdRosterShardsRejectAdmissionBeforeCopying(t *testing.T) {
	const id, collision = foundation.EntityID(1), foundation.EntityID(128)
	for _, limit := range []struct{ rows, bytes int }{{1, 1}, {2, baseWorkCacheBytes}} {
		old := &workCache{rowLimit: limit.rows, shards: &coldWorkShards{}}
		row := cachedWorkRow{size: limit.bytes}
		if !old.remember(id, row) || coldWorkShard(id) != coldWorkShard(collision) {
			t.Fatal("invalid bound or split test fixture")
		}
		next := &workCache{rowLimit: limit.rows, shards: &coldWorkShards{}}
		var accepted [coldWorkShardCount]uint32
		accepted[coldWorkShard(id)] = 1
		shared, copied, encodedBytes := next.shards.retain(old.shards, &accepted, []foundation.EntityID{id}, nil)
		next.bytes = encodedBytes
		if shared != 1 || copied != 0 || next.remember(collision, cachedWorkRow{size: 1}) ||
			next.shards.copied != 0 || next.rowCount() != 1 || next.bytes != limit.bytes {
			t.Fatal("a rejected admission cloned a bucket or exceeded a retention limit")
		}
	}
}

func TestColdRosterShardsRetainEntireExpandedCacheInOneShard(t *testing.T) {
	const count = mesh.MaxWorkCacheRows
	index := &WorkIndex{revisioned: true, cacheRows: count}
	prior := &workCache{rowLimit: count, shards: &coldWorkShards{}}
	next := &workCache{rowLimit: count, shards: &coldWorkShards{}}
	ids := make([]foundation.EntityID, count)
	markers := make([]eventWorkMarker, count)
	for i := range ids {
		// All low seven bits remain zero after the shard's shifts.
		id := foundation.EntityID(i+1) << 21
		ids[i], markers[i] = id, eventWorkMarker{id: id, revision: 3}
		if coldWorkShard(id) != 0 || !prior.remember(id, cachedWorkRow{size: 1, marker: 3}) {
			t.Fatalf("failed to seed row %d in the same shard", i)
		}
	}
	result := WorkSnapshot{Indexed: ids, Records: make([]Record, count)}
	var stats WorkTickSampleStats
	exact, retained := index.reuseCachedWorkRows(&result, prior, next, workMarkerRevisions{roster: markers}, true, nil, &stats)
	if len(exact) != 0 || len(retained) != 0 || next.rowCount() != count || next.bytes != count ||
		stats.MarkerRosterColdShardsShared != 1 || stats.MarkerRosterColdShardRowsCopied != 0 ||
		next.remember(ids[count-1]+1, cachedWorkRow{size: 1}) {
		t.Fatalf("expanded same-shard reuse lost rows or exceeded the bound: count=%d bytes=%d stats=%+v",
			next.rowCount(), next.bytes, stats)
	}
}

func BenchmarkColdRosterReuse11875(b *testing.B) {
	const count = 11_875
	owner := mesh.Authority{Node: "world-0", Incarnation: "one", Cell: "west"}
	top := &WorkTickTopology{actor: mesh.Identity{Node: owner.Node, Incarnation: owner.Incarnation}, scalarColdCell: owner.Cell}
	index := &WorkIndex{revisioned: true}
	for _, sharded := range []bool{false, true} {
		kind := "monolith"
		if sharded {
			kind = "sharded"
		}
		for _, changes := range []int{0, 4} {
			b.Run(fmt.Sprintf("%s/changes=%d", kind, changes), func(b *testing.B) {
				old := &workCache{node: owner.Node, rowLimit: mesh.MaxWorkCacheRows, clusterID: 1}
				if sharded {
					old.shards = &coldWorkShards{}
				}
				ids := make([]foundation.EntityID, count)
				markers := make([]eventWorkMarker, count)
				records := make([]Record, count)
				for i := range ids {
					id := foundation.EntityID(i + 1)
					ids[i] = id
					markers[i] = eventWorkMarker{id: id, revision: 1}
					row := Record{Authority: owner, State: entity.Snapshot{ID: id}, Revision: 1}
					row.Authority.Entity = id
					if !old.remember(id, cachedWorkRow{record: row, size: 512, marker: 1}) {
						b.Fatal("benchmark fixture exceeds cache bounds")
					}
				}
				for i := range changes {
					markers[i*(count/4)].revision = 2
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					snapshot := WorkSnapshot{Indexed: ids, Records: records}
					next := workCache{node: owner.Node, rowLimit: mesh.MaxWorkCacheRows, clusterID: 1}
					if sharded {
						next.shards = &coldWorkShards{}
					}
					var stats WorkTickSampleStats
					exact, retained := index.reuseCachedWorkRows(&snapshot, old, &next, workMarkerRevisions{roster: markers}, true, top, &stats)
					for _, i := range exact {
						entry, _ := old.row(ids[i])
						entry.marker, entry.record.Revision = 2, 2
						next.remember(ids[i], entry)
					}
					if len(exact) != changes || len(retained) != 0 || next.rowCount() != count {
						b.Fatal("benchmark lost an exact miss or reusable row")
					}
				}
			})
		}
	}
}
