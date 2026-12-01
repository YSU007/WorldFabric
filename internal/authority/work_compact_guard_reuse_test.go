package authority

import (
	"context"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestCompactGuardCacheRetainsLargeMoverSetWithinByteBudget(t *testing.T) {
	const movers = 625
	actor := mesh.Identity{Node: "worker", Incarnation: "current"}
	cache := compactGuardBases{actor: actor}
	row := Record{Authority: mesh.Authority{Node: actor.Node, Incarnation: actor.Incarnation},
		Revision: 1, State: entity.Snapshot{Spec: entity.Spec{Velocity: foundation.Vec2{X: 1}}}}
	for id := foundation.EntityID(1); id <= movers; id++ {
		row.Authority.Entity, row.State.ID = id, id
		cache.remember(row, 1024, 1)
	}
	if len(cache.rows) != movers || cache.bytes != movers*1024 {
		t.Fatalf("retained %d rows and %d bytes", len(cache.rows), cache.bytes)
	}
	row.Authority.Entity, row.State.ID = movers+1, movers+1
	cache.remember(row, maxCompactBaseBytes, 1)
	if len(cache.rows) != movers {
		t.Fatal("oversized addition exceeded the retained bytes budget")
	}
}

func TestCompactGuardCacheEnforcesExtendedRowBudget(t *testing.T) {
	const movers = 2048
	actor := mesh.Identity{Node: "worker", Incarnation: "current"}
	cache := compactGuardBases{actor: actor}
	row := Record{Authority: mesh.Authority{Node: actor.Node, Incarnation: actor.Incarnation},
		Revision: 1, State: entity.Snapshot{Spec: entity.Spec{Velocity: foundation.Vec2{X: 1}}}}
	for id := foundation.EntityID(1); id <= movers+1; id++ {
		row.Authority.Entity, row.State.ID = id, id
		cache.remember(row, 512, 1)
	}
	if len(cache.rows) != movers || cache.bytes != movers*512 {
		t.Fatalf("retained %d rows and %d bytes, want %d rows below the byte limit", len(cache.rows), cache.bytes, movers)
	}
}

func TestCompactGuardReuseRetainsWideCohortsPastOldLimit(t *testing.T) {
	ctx := context.Background()
	store, index, _, actor, _ := rosterStampFixture(t)
	testCompactGuardReuseLargeCohort(t, ctx, store, index, actor)
}

func TestNativeCompactGuardReuseRetainsWideCohortsPastOldLimit(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, kv, "wide-guard-reuse-"+id,
		stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "wide-guard-west")
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	testCompactGuardReuseLargeCohort(t, ctx, store, index, memberIdentity(west))
}

func testCompactGuardReuseLargeCohort(t *testing.T, ctx context.Context, store *Store, index *WorkIndex, actor mesh.Identity) {
	t.Helper()
	const movers = 1280
	var last Record
	for range movers {
		last = createMover(t, store, actor, 2)
	}
	read := func() (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
		t.Helper()
		snapshot, topology, stats, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
		if err != nil || topology == nil || len(snapshot.Records) != movers {
			t.Fatalf("sample has %d records, topology=%t, error=%v", len(snapshot.Records), topology != nil, err)
		}
		_, writer, err := topology.Topology(ctx, true)
		if err != nil || writer == nil {
			t.Fatalf("motion controls: writer=%t, error=%v", writer != nil, err)
		}
		return snapshot, writer, stats
	}
	_, _, initial := read()
	if initial.CanonicalRequests == 0 {
		t.Fatalf("cold sample did not hydrate from canonical records: %+v", initial)
	}
	if cache := index.cached.Load().compactGuardBases; len(cache.rows) != movers || cache.bytes > maxCompactBaseBytes {
		t.Fatalf("cold sample retained %d bases and %d bytes", len(cache.rows), cache.bytes)
	}
	snapshot, staleWriter, warm := read()
	if warm.CompactGuardReuseFullSamples != 1 || warm.CompactGuardReuseRows != movers ||
		warm.CompactGuardReuseMissRows != 0 || warm.CanonicalRequests != 0 {
		t.Fatalf("warm read did not reuse all %d bases: %+v", movers, warm)
	}
	// Change a row in the final physical cohort, which the old limit did not retain.
	state := last.State
	change := entity.Command{Target: last.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	if err := state.ApplyKinematics(change); err != nil {
		t.Fatal(err)
	}
	current, err := store.Commit(ctx, actor, last, Update{State: state})
	if err != nil {
		t.Fatal(err)
	}
	group := store.motionPages.pageGroup(last.Authority.Entity)
	start := len(snapshot.Records) - 1
	for start > 0 && store.motionPages.pageGroup(snapshot.Records[start-1].Authority.Entity) == group {
		start--
	}
	if start < 1024 {
		t.Fatalf("changed cohort starts at %d, expected it beyond the old row limit", start)
	}
	if rows, applied, err := staleWriter.TryCommitPageGuarded(ctx, snapshot.Records[start:], time.Now(), time.Second, nil); applied || err != nil || rows != nil {
		t.Fatalf("changed guard did not fence the old snapshot: applied=%t, rows=%d, error=%v", applied, len(rows), err)
	}
	refreshed, _, partial := read()
	if partial.CompactGuardReuseRows != start || partial.CompactGuardReuseMissRows != movers-start ||
		partial.CanonicalRequests == 0 || refreshed.Records[movers-1].Revision != current.Revision ||
		refreshed.Records[movers-1].State.Velocity != change.Vector {
		t.Fatalf("changed cohort did not read its current base, preserving other proofs: %+v", partial)
	}
	_, _, rewarmed := read()
	if rewarmed.CompactGuardReuseRows != movers || rewarmed.CanonicalRequests != 0 {
		t.Fatalf("refreshed cohort did not return to full reuse: %+v", rewarmed)
	}
	t.Logf("canonical requests cold=%d warm=%d refresh=%d rewarmed=%d; retained rows warm=%d refresh=%d rewarmed=%d",
		initial.CanonicalRequests, warm.CanonicalRequests, partial.CanonicalRequests, rewarmed.CanonicalRequests,
		warm.CompactGuardReuseRows, partial.CompactGuardReuseRows, rewarmed.CompactGuardReuseRows)
}

func TestNativeCompactGuardReuseOfCurrentMotion(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	backend := &compactFusionCountingEtcd{Etcd: kv, t: t}
	store, err := OpenStickyMotionPageGuardTopology(ctx, backend, "compact-guard-reuse-"+id, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "guard-west"), testMember("two", "east", "guard-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(west), memberIdentity(east)
	const count = 143
	first, err := store.Create(ctx, source, entity.Spec{
		Kind: "guard-mover", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"test": {Data: []byte("immutable")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < count; i++ {
		createMover(t, store, source, 3)
	}
	read := func(want int) (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
		t.Helper()
		snapshot, topology, stats, err := index.ListForCompactMotionGuardReuse(ctx, source)
		if err != nil || topology == nil || len(snapshot.Records) != want {
			t.Fatalf("sample has %d records, topology=%t, error=%v", len(snapshot.Records), topology != nil, err)
		}
		_, writer, err := topology.Topology(ctx, true)
		if err != nil || writer == nil {
			t.Fatalf("read did not contain current motion controls: %v", err)
		}
		return snapshot, writer, stats
	}

	_, _, firstStats := read(count)
	if firstStats.CompactGuardReuseAttempts != 0 || firstStats.CanonicalRequests == 0 {
		t.Fatalf("initial sample did not seed canonical proof: %+v", firstStats)
	}
	begin := backend.counts
	snapshot, writer, warmStats := read(count)
	if warmStats.CompactGuardReuseFullSamples != 1 || warmStats.CompactGuardReuseRows != count ||
		warmStats.CompactGuardReuseMissRows != 0 || warmStats.CanonicalRequests != 0 ||
		backend.counts.markers-begin.markers != 1 || backend.counts.total()-begin.total() != 1 {
		t.Fatalf("warm sample did not read current pages and controls in one call: %+v %+v", warmStats, backend.counts)
	}
	snapshot.Records[0].State.Components["test"].Data[0] = 'x'
	now := time.Now().UTC()
	moved, applied, err := writer.TryCommitPageGuarded(ctx, snapshot.Records, now, time.Second, nil)
	if !applied || err != nil || len(moved) != count {
		t.Fatalf("current cohort proof did not authorize one motion batch: %t %d %v", applied, len(moved), err)
	}
	withMotion, _, motionStats := read(count)
	if motionStats.CompactGuardReuseRows != count ||
		!reflect.DeepEqual(withMotion.Records[0].State, moved[0].State) || withMotion.Records[0].Revision != moved[0].Revision ||
		string(withMotion.Records[0].State.Components["test"].Data) != "immutable" {
		t.Fatalf("new page did not materialize correctly over cached base: %+v", motionStats)
	}

	old, staleWriter, _ := read(count)
	stored := storedRecord(t, store, first.Authority.Entity)
	change := entity.Command{Target: first.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	next := stored.State
	if err := next.ApplyKinematics(change); err != nil {
		t.Fatal(err)
	}
	stored, err = store.Commit(ctx, source, stored, Update{State: next})
	if err != nil {
		t.Fatal(err)
	}
	if rows, applied, err := staleWriter.TryCommitPageGuarded(ctx, old.Records, now, time.Second, nil); applied || err != nil || rows != nil {
		t.Fatalf("scalar mutation did not fence old cached cohort: %t %v", applied, err)
	}
	after, _, partial := read(count)
	if partial.CompactGuardReuseRows != 15 || partial.CompactGuardReuseMissRows != 128 || partial.CanonicalRequests == 0 ||
		after.Records[0].Revision != stored.Revision || after.Records[0].State.Velocity != change.Vector {
		t.Fatalf("changed cohort did not issue an exact reread while another reused: %+v", partial)
	}

	request := Migration{ID: OffloadMigrationID("compact-reuse"), Target: target, TargetCell: east.Cell,
		GeometryVersion: 1, Destination: stored.State}
	if _, err := store.Begin(ctx, source, stored, request); err != nil {
		t.Fatal(err)
	}
	advance(t, store, source, first.Authority.Entity, request.ID, Frozen)
	advance(t, store, source, first.Authority.Entity, request.ID, Transferring)
	advance(t, store, target, first.Authority.Entity, request.ID, TargetReady)
	advance(t, store, source, first.Authority.Entity, request.ID, Committing)
	offloaded := advance(t, store, target, first.Authority.Entity, request.ID, Committed)
	index.NoteStickyMotionMarkerDeparture(source.Node, offloaded)
	after, _, partial = read(count - 1)
	if slices.Contains(after.Indexed, first.Authority.Entity) || partial.CompactGuardReuseRows != 15 ||
		partial.CompactGuardReuseMissRows != 127 || partial.MarkerDeparturesProvedAbsent != 1 {
		t.Fatalf("source cohort did not refresh and remove migrated base: %+v", partial)
	}

	// A guard missing from the current marker transaction never asserts
	// cached base contents, even if the latest motion page still exists.
	guard := store.motionPages.baseGuardKey(west.Node, after.Records[len(after.Records)-1].Authority.Entity)
	if applied, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: guard, Delete: true}}); !applied || err != nil {
		t.Fatalf("remove cohort guard for fallback fixture: %v", err)
	}
	_, _, partial = read(count - 1)
	if partial.CompactGuardReuseRows != 127 || partial.CompactGuardReuseMissRows != 15 || partial.CanonicalRequests == 0 {
		t.Fatalf("absent guard did not cause exact reread: %+v", partial)
	}
}
