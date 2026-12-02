package authority

import (
	"context"
	"errors"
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

func TestStickyStandbyDescriptorDoesNotAdoptExistingWorlds(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	shape := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	cohort := []mesh.Standby{{Node: "alternate", Cell: "west", Zone: "west-b"}, {Node: "reserve", Cell: "west"}}
	if _, err := OpenStickyTopology(ctx, kv, "legacy-sticky", shape); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "legacy-sticky", shape, cohort); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("adopted legacy sticky marker: %v", err)
	}
	setupTopology(t, kv)
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "test/world", shape, cohort); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("adopted existing coupled layout: %v", err)
	}
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "invalid-standby", shape, []mesh.Standby{{Node: "other", Cell: "missing"}}); !errors.Is(err, ErrConflict) {
		t.Fatalf("configured standby outside fixed layout: %v", err)
	}
	first, err := OpenStickyTopologyWithStandbys(ctx, kv, "sticky-standby", shape, cohort)
	if err != nil {
		t.Fatal(err)
	}
	reversed := slices.Clone(cohort)
	slices.Reverse(reversed)
	other, err := OpenStickyTopologyWithStandbys(ctx, kv, "sticky-standby", shape, reversed)
	if err != nil || other.placementWriteFence != first.placementWriteFence {
		t.Fatalf("equivalent standby ordering changed the descriptor: %+v %v", other, err)
	}
	extra := append(reversed, mesh.Standby{Node: "added", Cell: "east"})
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "sticky-standby", shape, extra); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("reopened with a different cohort: %v", err)
	}
	if _, err := OpenStickyTopology(ctx, kv, "sticky-standby", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("legacy opener accepted standby descriptor: %v", err)
	}
}

func TestStickyStandbyTargetReplacementAllowsOutOfCellDestination(t *testing.T) {
	old := testMember("two", "east", "old-east-incarnation")
	assignments := topologyAssignments(10, "one")
	assignments[1].Node = "replacement"
	live := topologySnapshot{Topology: mesh.Topology{Version: 2, GeometryVersion: 1, StickyOwnership: true,
		Bounds: topologyBounds, Assignments: assignments}, revision: 10}
	record := Record{Authority: assign(1, 1, testMember("one", "west", "old-west-incarnation")),
		State: entity.Snapshot{Spec: entity.Spec{Position: foundation.Vec2{X: 4}}}}
	move := Migration{GeometryVersion: 1, Target: memberIdentity(old), TargetCell: "east",
		Destination: record.State}
	if !live.migrationTargetReplaced(record, move) {
		t.Fatal("replaced sticky target missed a destination outside target Cell")
	}
	live.StickyOwnership = false
	if live.migrationTargetReplaced(record, move) {
		t.Fatal("coupled target accepted a destination in another spatial Cell")
	}
}

// Run real scoped work, lease expiry, page staging, retarget and publish CAS
// against the same etcd used for the regular durable runtime.
func TestNativeStickyStandbyRecoversAnchoredRecordsAfterInterruptedPublication(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	backend := &stickyStandbyFaultKV{Etcd: kv}
	source := testMember("one", "west", "native-failed-boot")
	survivor := testMember("two", "east", "native-survivor-boot")
	first := testMember("alternate", "west", "native-staged-boot")
	second := testMember("reserve", "west", "native-promoted-boot")
	cohort := []mesh.Standby{{Node: first.Node, Cell: first.Cell, Zone: "west-b"}, {Node: second.Node, Cell: second.Cell, Zone: "west-c"}}
	shape := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, source.Node)}
	suffix, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	namespace := "native-sticky-standby-" + suffix
	store, err := OpenStickyTopologyWithStandbys(ctx, backend, namespace, shape, cohort)
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.TopologyState(ctx)
	if err != nil || before.Revision != store.placementWriteFence.Revision {
		t.Fatalf("bootstrap pair: %+v %v", before, err)
	}
	if _, err := store.EnsureEventDeadlineWorkIndex(ctx, 0); err != nil {
		t.Fatal(err)
	}
	for _, member := range []mesh.Member{survivor, first, second} {
		attachStickyTestMember(t, ctx, kv, store, member, 20)
	}
	sourceLease := attachStickyTestMember(t, ctx, kv, store, source, 3)
	sourceActor, survivorActor := memberIdentity(source), memberIdentity(survivor)
	anchored := createAt(t, store, sourceActor, 2)
	anchored = addTimer(t, store, sourceActor, anchored)
	stable := createAt(t, store, survivorActor, 12)
	key := commandKey("sticky-standby-native-move", "east")
	update := moving(anchored.State, 12)
	anchored, err = store.Commit(ctx, sourceActor, anchored, Update{State: update, Timers: anchored.Timers, Key: &key})
	if err != nil {
		t.Fatal(err)
	}
	stable, err = store.Commit(ctx, survivorActor, stable, Update{State: moving(stable.State, 2)})
	if err != nil {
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
			t.Fatal("source lease remained live")
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err := kv.KeepAlive(ctx, sourceLease.ID); !errors.Is(err, authoritykv.ErrLeaseExpired) {
		t.Fatalf("source expiration was not observed by etcd: %v", err)
	}

	planning := func(id string, standby mesh.Standby) mesh.TopologyPlan {
		p := mesh.TopologyPlan{ID: id, ExpectedVersion: 1, Assignments: slices.Clone(shape.Assignments)}
		p.Assignments[0].Node, p.Assignments[0].Zone = standby.Node, standby.Zone
		return p
	}
	plan := planning("sticky-failover", cohort[0])
	unauthorized := planning("unconfigured-zone", mesh.Standby{Node: first.Node, Cell: first.Cell, Zone: "unexpected"})
	if _, err := store.ApplyFailover(ctx, unauthorized, source.Node, memberIdentity(first)); !errors.Is(err, ErrFenced) {
		t.Fatalf("accepted unapproved owner replacement route: %v", err)
	}
	change := planning("moves-boundary", cohort[0])
	change.Assignments[0].Bounds.Max.X = 9
	change.Assignments[1].Bounds.Min.X = 9
	if _, err := store.ApplyFailover(ctx, change, source.Node, memberIdentity(first)); !errors.Is(err, ErrFenced) {
		t.Fatalf("owner-only replacement changed geometry: %v", err)
	}

	entityKey := store.recordKey(anchored.Authority.Entity)
	backend.dropBefore, backend.dropAfter = entityKey, entityKey
	if _, err := store.ApplyFailover(ctx, plan, source.Node, memberIdentity(first)); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("invalid error for pre-CAS interruption: %v", err)
	}
	progressBefore, revisionBefore, err := store.readStandbyRecovery(ctx, store.kv.Get)
	if err != nil || revisionBefore <= 0 || progressBefore.Scan != standbyScanSource || progressBefore.After != "" {
		t.Fatalf("interruption advanced durable page: %+v %d %v", progressBefore, revisionBefore, err)
	}
	if got := storedRecord(t, store, anchored.Authority.Entity); got.Revision != anchored.Revision {
		t.Fatalf("pre-CAS interruption wrote the entity: %+v", got)
	}

	if _, err := store.ApplyFailover(ctx, plan, source.Node, memberIdentity(first)); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("missing post-stage interruption: %v", err)
	}
	staged := storedRecord(t, store, anchored.Authority.Entity)
	if staged.Authority.Node != first.Node || staged.Authority.Cell != "west" || staged.Authority.Epoch != anchored.Authority.Epoch+1 ||
		staged.State.Position != anchored.State.Position {
		t.Fatalf("out-of-Cell anchor was not staged: %+v", staged)
	}
	if top, err := store.TopologyState(ctx); err != nil || top.Revision != before.Revision {
		t.Fatalf("stage changed public topology: %+v %v", top, err)
	}
	if _, _, err := store.GetActivePlacement(ctx, anchored.Authority.Entity); !errors.Is(err, ErrFenced) {
		t.Fatalf("staged target provided active placement: %v", err)
	}
	if _, err := store.Commit(ctx, memberIdentity(first), staged, Update{State: moving(staged.State, 13)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("staged target served authority before publish: %v", err)
	}
	if _, err := store.Commit(ctx, sourceActor, anchored, Update{State: anchored.State, Timers: anchored.Timers}); !errors.Is(err, ErrFenced) {
		t.Fatalf("expired source could write during recovery: %v", err)
	}
	if _, err := store.ApplyFailover(ctx, planning(plan.ID, cohort[1]), source.Node, memberIdentity(second)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("retargeted while staged worker was leased: %v", err)
	}
	if err := store.Detach(ctx, memberIdentity(first)); err != nil {
		t.Fatal(err)
	}

	backend.dropAfter = store.topologyReceiptKey(plan.ID)
	committed, err := store.ApplyFailover(ctx, planning("replacement-attempt", cohort[1]), source.Node, memberIdentity(second))
	if err != nil || committed.Version != before.Topology.Version+1 ||
		committed.EffectiveGeometryVersion() != before.Topology.EffectiveGeometryVersion() ||
		!committed.StickyOwnership || committed.ChangeID != plan.ID || backend.dropAfter != "" {
		t.Fatalf("recovery did not reconcile lost publication acknowledgement: %+v %v", committed, err)
	}
	reopened, err := OpenStickyTopologyWithStandbys(ctx, backend, namespace, shape, cohort)
	if err != nil || reopened.placementWriteFence != store.placementWriteFence {
		t.Fatalf("published route failed to reopen fixed descriptor: %+v %v", reopened, err)
	}
	row, placement, err := reopened.GetActivePlacement(ctx, anchored.Authority.Entity)
	if err != nil || placement.Cell != "east" || placement.TopologyRevision <= before.Revision ||
		row.Authority.Cell != "west" || row.Authority.Node != second.Node || row.Authority.Epoch != staged.Authority.Epoch+1 ||
		row.Fencing == staged.Fencing || !reflect.DeepEqual(row.State, anchored.State) || !reflect.DeepEqual(row.Timers, anchored.Timers) {
		t.Fatalf("published sticky anchor or simulation state: %+v %+v %v", row, placement, err)
	}
	if other := storedRecord(t, reopened, stable.Authority.Entity); other.Revision != stable.Revision {
		t.Fatalf("entity spatially inside failed Cell but owned by survivor was changed: %+v", other)
	}
	if found, err := reopened.LookupReceipt(ctx, anchored.Authority.Entity, key); !found || err != nil {
		t.Fatalf("move receipt did not survive: %t %v", found, err)
	}
	if _, err := reopened.Commit(ctx, memberIdentity(first), staged, Update{State: staged.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("retargeted writer committed after publish: %v", err)
	}
	if _, err := reopened.Commit(ctx, memberIdentity(second), row, Update{State: moving(row.State, 14), Timers: row.Timers}); err != nil {
		t.Fatalf("published standby could not write remote-position record: %v", err)
	}
	if _, err := reopened.ApplyTopology(ctx, mesh.TopologyPlan{ID: "still-fixed", ExpectedVersion: committed.Version,
		Assignments: committed.Assignments}); !errors.Is(err, ErrStickyFixedLayout) {
		t.Fatalf("topology mutation bypassed fixed sticky mode: %v", err)
	}
}

func attachStickyTestMember(t *testing.T, ctx context.Context, kv *authoritykv.Etcd, store *Store, member mesh.Member, ttl int64) authoritykv.Lease {
	t.Helper()
	lease, err := kv.GrantLease(ctx, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AttachWithEventDeadlineWorkIndex(ctx, member, lease.ID); err != nil {
		t.Fatal(err)
	}
	return lease
}

type stickyStandbyFaultKV struct {
	*authoritykv.Etcd
	dropBefore string
	dropAfter  string
}

func (k *stickyStandbyFaultKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	hasKey := func(key string) bool {
		return key != "" && slices.ContainsFunc(writes, func(write authoritykv.Write) bool { return write.Key == key })
	}
	if hasKey(k.dropBefore) {
		k.dropBefore = ""
		return false, authoritykv.ErrUnavailable
	}
	ok, err := k.Etcd.Transact(ctx, checks, writes)
	if ok && err == nil && hasKey(k.dropAfter) {
		k.dropAfter = ""
		return false, authoritykv.ErrResultUnknown
	}
	return ok, err
}
