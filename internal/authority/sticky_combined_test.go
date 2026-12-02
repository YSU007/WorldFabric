package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func combinedStandbyCohort() []mesh.Standby {
	return []mesh.Standby{{Node: "reserve", Cell: "west"}}
}

func TestStickyCombinedDescriptorRequiresItsOriginalModeAndInitialShape(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	shape, spares := stickyBoundaryShape(), combinedStandbyCohort()
	if _, err := OpenStickyGeometryTopology(ctx, kv, "geometry-only", shape); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "standby-only", shape, spares); err != nil {
		t.Fatal(err)
	}
	for _, namespace := range []string{"geometry-only", "standby-only"} {
		if _, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, namespace, shape, spares); !errors.Is(err, ErrPlacementMode) {
			t.Fatalf("combined opener changed existing namespace %s: %v", namespace, err)
		}
	}
	store, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "combined", shape, spares)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopology(ctx, kv, "combined", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("original sticky opener adopted combined envelope: %v", err)
	}
	if _, err := OpenStickyGeometryTopology(ctx, kv, "combined", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("geometry-only opener adopted combined envelope: %v", err)
	}
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "combined", shape, spares); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("standby-only opener adopted combined envelope: %v", err)
	}
	changed := append(spares, mesh.Standby{Node: "other", Cell: "east"})
	if _, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "combined", shape, changed); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("combined opener changed the persisted standby cohort: %v", err)
	}
	for _, member := range []mesh.Member{testMember("one", "west", "west-boot"), testMember("two", "east", "east-boot")} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	edited, err := store.ApplyStickyGeometry(ctx, stickyBoundaryPlan())
	if err != nil {
		t.Fatal(err)
	}
	differentInitial := shape
	differentInitial.Assignments = edited.Assignments
	if _, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "combined", differentInitial, spares); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("combined opener accepted the current bounds as the initial descriptor: %v", err)
	}
	reopened, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "combined", shape, spares)
	if err != nil {
		t.Fatal(err)
	}
	topology, err := reopened.Topology(ctx)
	if err != nil || !reflect.DeepEqual(topology, edited) {
		t.Fatalf("reopened topology did not retain the current bounds: %+v %v", topology, err)
	}
}

func TestStickyCombinedBeginComparesStandbyReservationInsideCAS(t *testing.T) {
	ctx := context.Background()
	kv := &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()}
	store, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "reservation-race", stickyBoundaryShape(), combinedStandbyCohort())
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "west-boot"), testMember("two", "east", "east-boot")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(west), memberIdentity(east)
	row := createAt(t, store, source, 8)
	move := Migration{ID: OffloadMigrationID("race"), Target: target, TargetCell: east.Cell, GeometryVersion: 1, Destination: row.State}
	kv.beforeRevision = func() {
		ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: store.standbyRecoveryKey(), Data: []byte("injected reservation")}})
		if !ok || err != nil {
			t.Fatalf("inject reservation before Begin: %t %v", ok, err)
		}
	}
	if _, err := store.Begin(ctx, source, row, move); !errors.Is(err, ErrFrozen) {
		t.Fatalf("begin wrote after standby won admission: %v", err)
	}
	if _, found, err := kv.Get(ctx, store.stickyOffloadKey()); err != nil || found {
		t.Fatalf("rejected begin occupied the offload slot: %t %v", found, err)
	}
	if got := storedRecord(t, store, row.Authority.Entity); !reflect.DeepEqual(got, row) {
		t.Fatalf("rejected begin rewrote entity: %+v", got)
	}
}

func TestStickyCombinedReadyTargetCanFinishWhileStandbyIsReserved(t *testing.T) {
	ctx := context.Background()
	kv := &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "ready-recovery", stickyBoundaryShape(), combinedStandbyCohort())
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "west-boot"), testMember("two", "east", "east-boot")
	spare := testMember("reserve", "west", "spare-boot")
	for _, member := range []mesh.Member{west, east, spare} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(west), memberIdentity(east)
	kv.leasedReplacement = store.memberKey(spare.Node)
	row := createAt(t, store, source, 8)
	move := Migration{ID: OffloadMigrationID("ready"), Target: target, TargetCell: east.Cell, GeometryVersion: 1, Destination: row.State}
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	advance(t, store, source, row.Authority.Entity, move.ID, Frozen)
	advance(t, store, source, row.Authority.Entity, move.ID, Transferring)
	advance(t, store, target, row.Authority.Entity, move.ID, TargetReady)
	loseGeometryTestMember(t, store, kv, source)
	plan := mesh.TopologyPlan{ID: "ready-source-failover", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	if _, err := store.ApplyFailover(ctx, plan, source.Node, memberIdentity(spare)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("standby superseded a live Ready target: %v", err)
	}
	if _, rev, err := store.readStandbyRecovery(ctx, store.kv.Get); err != nil || rev == 0 {
		t.Fatalf("standby did not reserve control while waiting for Ready: %d %v", rev, err)
	}
	advance(t, store, target, row.Authority.Entity, move.ID, Recovering)
	completed := advance(t, store, target, row.Authority.Entity, move.ID, Committed)
	if _, found, err := kv.Get(ctx, store.stickyOffloadKey()); err != nil || found {
		t.Fatalf("Ready target did not clear the active slot: %t %v", found, err)
	}
	if _, err := store.ApplyFailover(ctx, plan, source.Node, memberIdentity(spare)); err != nil {
		t.Fatal(err)
	}
	if got := storedRecord(t, store, row.Authority.Entity); !reflect.DeepEqual(got, completed) {
		t.Fatalf("standby also claimed already offloaded authority: %+v", got)
	}
}

func TestStickyCombinedReplacedDestinationDoesNotAbandonReadySlot(t *testing.T) {
	ctx := context.Background()
	kv := &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyGeometryTopologyWithStandbys(ctx, kv, "failed-target", stickyBoundaryShape(), combinedStandbyCohort())
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "west-boot"), testMember("two", "east", "east-boot")
	spare := testMember("reserve", "west", "spare-boot")
	for _, member := range []mesh.Member{west, east, spare} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(east), memberIdentity(west)
	kv.leasedReplacement = store.memberKey(spare.Node)
	row := createAt(t, store, source, 12)
	move := Migration{ID: OffloadMigrationID("ready-destination"), Target: target, TargetCell: west.Cell,
		GeometryVersion: 1, Destination: row.State}
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	advance(t, store, source, row.Authority.Entity, move.ID, Frozen)
	advance(t, store, source, row.Authority.Entity, move.ID, Transferring)
	advance(t, store, target, row.Authority.Entity, move.ID, TargetReady)
	loseGeometryTestMember(t, store, kv, target)
	plan := mesh.TopologyPlan{ID: "ready-target-failover", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	topology, err := store.ApplyFailover(ctx, plan, target.Node, memberIdentity(spare))
	if err != nil {
		t.Fatal(err)
	}
	edit := mesh.TopologyPlan{ID: "edit-after-abort", ExpectedVersion: topology.Version, Assignments: topologyAssignments(6, spare.Node)}
	if _, err := store.ApplyStickyGeometry(ctx, edit); !errors.Is(err, ErrFrozen) {
		t.Fatalf("geometry skipped a Ready slot with a replaced target: %v", err)
	}
	if _, err := store.Advance(ctx, source, row.Authority.Entity, move.ID, Committing); !errors.Is(err, ErrNoMember) {
		t.Fatalf("replaced target was not returned as unavailable: %v", err)
	}
	aborted := advance(t, store, source, row.Authority.Entity, move.ID, Aborted)
	if aborted.Authority != row.Authority || aborted.Fencing != row.Fencing || !reflect.DeepEqual(aborted.State, row.State) {
		t.Fatalf("abort changed source authority: %+v", aborted)
	}
	if _, err := store.ApplyStickyGeometry(ctx, edit); err != nil {
		t.Fatalf("geometry retained a released Ready slot: %v", err)
	}
}

func TestNativeStickyCombinedStandbyAbortsPreReadyAndKeepsEditedGeometry(t *testing.T) {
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
	backend := &stickyStandbyFaultKV{Etcd: kv}
	suffix, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	namespace := "native-sticky-combined-" + suffix
	initial, cohort := stickyBoundaryShape(), combinedStandbyCohort()
	open := func() *Store {
		t.Helper()
		store, err := OpenStickyGeometryTopologyWithStandbys(ctx, backend, namespace, initial, cohort)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	store := open()
	marker, _, err := kv.Get(ctx, store.placementModeKey())
	if err != nil || marker.Revision != store.placementWriteFence.Revision {
		t.Fatalf("initial mode marker: %+v %v", marker, err)
	}
	if _, err := store.EnsureEventDeadlineWorkIndex(ctx, 0); err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "old-west"), testMember("two", "east", "old-east")
	spare := testMember("reserve", "west", "old-spare")
	for _, member := range []mesh.Member{east, spare} {
		attachStickyTestMember(t, ctx, kv, store, member, 30)
	}
	lease := attachStickyTestMember(t, ctx, kv, store, west, 3)
	source, target := memberIdentity(west), memberIdentity(east)
	row := addTimer(t, store, source, createAt(t, store, source, 8))
	edited, err := store.ApplyStickyGeometry(ctx, stickyBoundaryPlan())
	if err != nil || edited.Version != 2 || edited.EffectiveGeometryVersion() != 2 {
		t.Fatalf("initial boundary move did not publish: %+v %v", edited, err)
	}
	move := Migration{ID: OffloadMigrationID("pre-ready-source-dies"), Target: target,
		TargetCell: east.Cell, GeometryVersion: edited.EffectiveGeometryVersion(), Destination: row.State}
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	for {
		_, found, err := kv.Get(ctx, store.memberKey(source.Node))
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("source lease did not expire")
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err := kv.KeepAlive(ctx, lease.ID); !errors.Is(err, authoritykv.ErrLeaseExpired) {
		t.Fatalf("old source lease did not expire: %v", err)
	}
	failover := mesh.TopologyPlan{ID: "combined-failover", ExpectedVersion: edited.Version, Assignments: topologyAssignments(6, spare.Node)}
	backend.dropAfter = store.recordKey(row.Authority.Entity)
	if _, err := store.ApplyFailover(ctx, failover, source.Node, memberIdentity(spare)); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("stage did not lose its committed response: %v", err)
	}
	if _, exists, err := kv.Get(ctx, store.stickyOffloadKey()); err != nil || exists {
		t.Fatalf("standby staged abort did not release the persisted slot: %t %v", exists, err)
	}
	stage, err := store.InspectMigration(ctx, row.Authority.Entity, move.ID)
	if err != nil || stage.Metadata == nil || stage.Metadata.Stage != Aborted {
		t.Fatalf("aborted migration receipt unavailable: %+v %v", stage, err)
	}
	blocked := mesh.TopologyPlan{ID: "blocked", ExpectedVersion: edited.Version, Assignments: topologyAssignments(9, west.Node)}
	if _, err := store.ApplyStickyGeometry(ctx, blocked); !errors.Is(err, ErrFrozen) {
		t.Fatalf("geometry published while standby progress remained durable: %v", err)
	}
	if _, _, err := store.GetActivePlacement(ctx, row.Authority.Entity); !errors.Is(err, ErrFenced) {
		t.Fatalf("staged standby published authority prematurely: %v", err)
	}
	backend.dropAfter = store.topologyReceiptKey(failover.ID)
	published, err := store.ApplyFailover(ctx, failover, source.Node, memberIdentity(spare))
	if err != nil || published.Version != edited.Version+1 || published.EffectiveGeometryVersion() != edited.EffectiveGeometryVersion() ||
		published.Assignments[0].Bounds.Min.X != 6 || backend.dropAfter != "" {
		t.Fatalf("owner-only publication reverted bounds or lost receipt handling: %+v %v", published, err)
	}
	store = open()
	promoted, placement, err := store.GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || placement.Cell != "east" || promoted.Authority.Node != spare.Node ||
		promoted.Authority.Epoch != row.Authority.Epoch+1 || promoted.Fencing == row.Fencing ||
		!reflect.DeepEqual(promoted.State, row.State) || !reflect.DeepEqual(promoted.Timers, row.Timers) {
		t.Fatalf("reopen did not preserve off-cell recovered state: %+v %+v %v", promoted, placement, err)
	}
	if _, err := store.Commit(ctx, source, row, Update{State: row.State, Timers: row.Timers}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old owner wrote after mixed-mode recovery: %v", err)
	}
	final, err := store.ApplyStickyGeometry(ctx, mesh.TopologyPlan{ID: "combined-second-move",
		ExpectedVersion: published.Version, Assignments: topologyAssignments(9, spare.Node)})
	if err != nil || final.Version != published.Version+1 || final.EffectiveGeometryVersion() != published.EffectiveGeometryVersion()+1 {
		t.Fatalf("post-restart edit failed on current standby assignment: %+v %v", final, err)
	}
	current, placement, err := open().GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || placement.Cell != "west" || !reflect.DeepEqual(current, promoted) {
		t.Fatalf("second edit rewrote the recovered entity: %+v %+v %v", current, placement, err)
	}
	gotMarker, _, err := kv.Get(ctx, store.placementModeKey())
	if err != nil || gotMarker.Revision != marker.Revision || !bytes.Equal(gotMarker.Data, marker.Data) {
		t.Fatalf("combined lifecycle rewrote the immutable mode marker: %+v %v", gotMarker, err)
	}
}
