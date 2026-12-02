package authority

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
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
	if fallback.MarkerRosterStampMisses != 1 || fallback.MarkerDeltaProofs != 1 ||
		fallback.MarkerRosterColdShardsShared != 1 || fallback.MarkerRosterColdShardRowsCopied != 2 {
		t.Fatalf("proved marker delta did not retain unaffected rows: %+v", fallback)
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

func TestColdRosterShardsReuseVerifiedWatchThroughDeletionAndCompaction(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterWatchFloorFixture(t)
	index.EnableShardedColdRoster()
	first := createRosterCacheRow(t, store, actor, "before")
	departing := createRosterCacheRow(t, store, actor, "departing")
	keeper := createRosterCacheRow(t, store, actor, "keeper")
	readRosterCache(t, index, actor)
	earlier, _, _ := readRosterCache(t, index, actor)
	old := index.cached.Load()
	if old.shards == nil || old.incarnation != actor.Incarnation {
		t.Fatal("warm sample did not retain an actor-bound cache")
	}

	modified, err := entity.Restore(first.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := modified.Apply(entity.Command{Target: first.Authority.Entity, Kind: entity.SetComponent, Key: "public",
		Component: entity.Component{Public: true, Data: []byte("after")}}); err != nil {
		t.Fatal(err)
	}
	current, err := store.Commit(ctx, actor, first, Update{State: modified.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := store.Commit(ctx, actor, departing, Update{State: departing.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	added := createRosterCacheRow(t, store, actor, "added")
	backend.events = []authoritykv.PrefixWatchEvent{
		markerWatchPut(store.workKey(actor.Node, current.Authority.Entity), current.Revision),
		markerWatchDelete(store.workKey(actor.Node, departing.Authority.Entity), deleted.Revision),
		markerWatchPut(store.workKey(actor.Node, added.Authority.Entity), added.Revision),
	}
	watched, _, stats := readRosterCache(t, index, actor)
	cache := index.cached.Load()
	if !slices.Equal(watched.Indexed, []foundation.EntityID{first.Authority.Entity, keeper.Authority.Entity, added.Authority.Entity}) ||
		watched.Records[0].Revision != current.Revision || string(watched.Records[0].State.Components["public"].Data) != "after" ||
		stats.MarkerWatchFloorProofs != 1 || stats.MarkerWatchDeletes != 1 || stats.MarkerRosterColdShardsShared != 1 ||
		cache.rowCount() != 3 {
		t.Fatalf("watched revision did not refresh or remove changed rows: %+v", stats)
	}
	if _, has := cache.row(departing.Authority.Entity); has {
		t.Fatal("a retained shard resurrected the deleted entity")
	}
	if _, had := old.row(departing.Authority.Entity); !had || string(earlier.Records[0].State.Components["public"].Data) != "before" {
		t.Fatal("watch updates changed an earlier snapshot")
	}
	watched.Records[0].State.Components["public"].Data[0] = 'X'
	if saved, _ := cache.row(current.Authority.Entity); string(saved.record.State.Components["public"].Data) != "after" {
		t.Fatal("returned components aliased the shared cache")
	}

	compactedIn := createRosterCacheRow(t, store, actor, "compacted-in")
	backend.progressErr = authoritykv.ErrSnapshotCompacted
	after, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerWatchFloorFallbacks != 1 || stats.MarkerWatchFloorProofs != 0 || stats.MarkerDeltaProofs != 1 ||
		stats.MarkerRosterColdShardsShared != 3 || !backend.streams[0].closed || len(after.Indexed) != 4 ||
		after.Indexed[3] != compactedIn.Authority.Entity || slices.Contains(after.Indexed, departing.Authority.Entity) {
		t.Fatalf("compaction did not fall back to a complete proof: %+v", stats)
	}

	index.markerWatch.Load().retryAfter = time.Time{}
	reopened := createRosterCacheRow(t, store, actor, "reopened")
	backend.progressErr = nil
	backend.events = []authoritykv.PrefixWatchEvent{markerWatchPut(store.workKey(actor.Node, reopened.Authority.Entity), reopened.Revision)}
	restarted, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerWatchFloorProofs != 1 || stats.MarkerRosterColdShardsShared != 4 || len(backend.starts) != 2 ||
		backend.starts[1].Revision != after.Revision || len(restarted.Records) != 5 {
		t.Fatalf("reopened watch did not retain the proved fallback: %+v", stats)
	}

	// Without a departure hint a same-size replacement cannot be proved by
	// the delta count. After another compaction, a full scan must take over.
	if _, err := store.Commit(ctx, actor, keeper, Update{State: keeper.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	replacement := createRosterCacheRow(t, store, actor, "replacement")
	backend.progressErr = authoritykv.ErrSnapshotCompacted
	full, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerWatchFloorFallbacks != 1 || stats.MarkerDeltaProofs != 0 || stats.FullMarkerRows != 5 ||
		stats.MarkerRosterColdSharded || index.cached.Load().shards != nil ||
		slices.Contains(full.Indexed, keeper.Authority.Entity) || full.Indexed[4] != replacement.Authority.Entity {
		t.Fatalf("unproved compacted replacement bypassed the full read: %+v", stats)
	}
}

func TestColdRosterShardsDoNotReuseAnotherIncarnationsAuthority(t *testing.T) {
	ctx := context.Background()
	store, index, backend, oldActor := rosterWatchFloorFixture(t)
	index.EnableShardedColdRoster()
	row := createRosterCacheRow(t, store, oldActor, "before")
	readRosterCache(t, index, oldActor)
	readRosterCache(t, index, oldActor)
	prior := index.cached.Load()

	member := testMember(oldActor.Node, "west", "replacement")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	stillOld, _, stats := readRosterCache(t, index, actor)
	if len(stillOld.Records) != 1 || stillOld.Records[0].Authority != row.Authority ||
		stats.MarkerRosterStampProofs != 1 || stats.CanonicalRequests != 1 || stats.MarkerRosterColdCachedRows != 0 ||
		stats.MarkerRosterColdShardsShared != 0 || index.cached.Load().incarnation != actor.Incarnation {
		t.Fatalf("new incarnation shared the dormant old owner cache: %+v", stats)
	}
	current, err := store.Recover(ctx, actor, row.Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	backend.events = []authoritykv.PrefixWatchEvent{markerWatchPut(store.workKey(actor.Node, row.Authority.Entity), current.Revision)}
	recovered, _, stats := readRosterCache(t, index, actor)
	entry, found := index.cached.Load().row(row.Authority.Entity)
	old, stillHeld := prior.row(row.Authority.Entity)
	if !found || !stillHeld || old.record.Authority != row.Authority || recovered.Records[0].Authority != current.Authority ||
		current.Authority.Epoch != row.Authority.Epoch+1 || row.Fencing == current.Fencing ||
		entry.marker != current.Revision || stats.MarkerWatchFloorProofs != 1 || stats.CanonicalRequests != 1 {
		t.Fatalf("new epoch did not replace the old immutable row: %+v", stats)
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
	prior := &workCache{node: "owner", clusterID: 1, incarnation: "worker", rowLimit: count, shards: &coldWorkShards{}}
	next := &workCache{node: "owner", clusterID: 1, incarnation: "worker", rowLimit: count, shards: &coldWorkShards{}}
	ids := make([]foundation.EntityID, count)
	markers := make([]eventWorkMarker, count)
	for i := range ids {
		// All low seven bits remain zero after the shard's shifts.
		id := foundation.EntityID(i+1) << 21
		ids[i], markers[i] = id, eventWorkMarker{id: id, revision: 3}
		row := Record{Authority: mesh.Authority{Node: prior.node, Incarnation: prior.incarnation, Entity: id}}
		if coldWorkShard(id) != 0 || !prior.remember(id, cachedWorkRow{record: row, size: 1, marker: 3}) {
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
				old := &workCache{node: owner.Node, rowLimit: mesh.MaxWorkCacheRows, clusterID: 1, incarnation: owner.Incarnation}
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
					next := workCache{node: owner.Node, rowLimit: mesh.MaxWorkCacheRows, clusterID: 1, incarnation: owner.Incarnation}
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
