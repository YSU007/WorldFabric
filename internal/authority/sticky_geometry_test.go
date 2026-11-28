package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func stickyBoundaryShape() mesh.Topology {
	return mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
}

func stickyBoundaryPlan() mesh.TopologyPlan {
	return mesh.TopologyPlan{ID: "move-sticky-boundary", ExpectedVersion: 1, Assignments: topologyAssignments(6, "one")}
}

func openStickyBoundaryFixture(t *testing.T, kv authoritykv.Store) (*Store, mesh.Member, mesh.Member) {
	t.Helper()
	ctx := context.Background()
	store, err := OpenStickyGeometryTopology(ctx, kv, "sticky-boundary-fixture", stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "stable-west"), testMember("two", "east", "stable-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	return store, west, east
}

func TestStickyBoundaryPublishesOnlyLayoutAndReceipt(t *testing.T) {
	ctx := context.Background()
	kv := &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()}
	store, west, east := openStickyBoundaryFixture(t, kv)
	source := memberIdentity(west)
	row := addTimer(t, store, source, createMover(t, store, source, 8))
	writer, motion := motionRows(t, store, source)
	key := store.recordKey(row.Authority.Entity)
	before, _, err := kv.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	plan := stickyBoundaryPlan()
	initial, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	kv.watchPublication = true
	proposed, err := store.ApplyStickyGeometry(ctx, plan)
	kv.watchPublication = false
	if err != nil || !proposed.StickyOwnership || proposed.Version != 2 || proposed.EffectiveGeometryVersion() != 2 ||
		len(kv.writes) != 2 || kv.writes[0].Key != store.topologyKey() || kv.writes[1].Key != store.topologyReceiptKey(plan.ID) {
		t.Fatalf("geometry publication rewrote canonical state: %+v %+v %v", proposed, kv.writes, err)
	}
	raw, _, err := kv.Get(ctx, key)
	if err != nil || raw.Revision != before.Revision || !bytes.Equal(raw.Data, before.Data) {
		t.Fatalf("publication changed canonical row: %+v %v", raw, err)
	}
	current, placement, err := store.GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || placement.Cell != "east" || placement.GeometryVersion != 2 || placement.TopologyRevision <= initial.Revision ||
		!reflect.DeepEqual(current, row) {
		t.Fatalf("published boundary conflated placement with authority: %+v %+v %v", current, placement, err)
	}
	if len(motion) != 1 {
		t.Fatalf("missing motion provenance: %+v", motion)
	}
	if _, err := writer.Commit(ctx, motion, row.Timers[0].At.Add(-5*time.Second), time.Second); !errors.Is(err, ErrFenced) {
		t.Fatalf("motion prepared under previous topology wrote after publication: %v", err)
	}
	if _, err := store.Create(ctx, source, entity.Spec{Kind: "old-spawn", Position: row.State.Position}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old geometric Cell admitted new placement: %v", err)
	}
	if got := createAt(t, store, memberIdentity(east), 8); got.Authority.Cell != "east" {
		t.Fatalf("new entity did not use current spatial routing: %+v", got)
	}
	if replay, err := store.ApplyStickyGeometry(ctx, plan); err != nil || !reflect.DeepEqual(replay, proposed) {
		t.Fatalf("published receipt did not replay the latest geometry result: %+v %v", replay, err)
	}
	if reopened, err := OpenStickyGeometryTopology(ctx, kv, "sticky-boundary-fixture", stickyBoundaryShape()); err != nil || reopened.placementWriteFence != store.placementWriteFence {
		t.Fatalf("geometry-edit namespace did not reopen with its initial descriptor: %+v %v", reopened, err)
	}
	otherShape := stickyBoundaryShape()
	otherShape.Assignments = topologyAssignments(7, "one")
	if _, err := OpenStickyGeometryTopology(ctx, kv, "sticky-boundary-fixture", otherShape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("reopen changed its immutable initial geometry: %v", err)
	}
}

func TestStickyBoundaryInterlocksBothSidesOfOffload(t *testing.T) {
	ctx := context.Background()
	kv := &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()}
	store, west, east := openStickyBoundaryFixture(t, kv)
	source, target := memberIdentity(west), memberIdentity(east)
	row := createAt(t, store, source, 8)
	move := Migration{ID: OffloadMigrationID("operator"), Target: target, TargetCell: east.Cell, GeometryVersion: 1, Destination: row.State}
	plan := stickyBoundaryPlan()
	kv.beforePlain = func() {
		if _, err := store.Begin(ctx, source, row, move); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ApplyStickyGeometry(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatalf("competing offload did not fence sampled empty slot: %v", err)
	}
	if _, err := store.ApplyStickyGeometry(ctx, plan); !errors.Is(err, ErrFrozen) {
		t.Fatalf("known active offload allowed publication: %v", err)
	}
	other := createAt(t, store, source, 7)
	otherMove := move
	otherMove.ID, otherMove.Destination = OffloadMigrationID("parallel"), other.State
	if _, err := store.Begin(ctx, source, other, otherMove); !errors.Is(err, ErrFrozen) {
		t.Fatalf("singleton slot admitted two outstanding scalar offloads: %v", err)
	}
	if _, err := store.AdvanceBatch(ctx, target, source, target, []HandoffRef{{Entity: row.Authority.Entity, ID: move.ID}}, TargetReady); !errors.Is(err, ErrStickyOffloadRequired) {
		t.Fatalf("batch advance bypassed scalar slot discipline: %v", err)
	}
	aborted, err := store.Advance(ctx, source, row.Authority.Entity, move.ID, Aborted)
	if err != nil || aborted.Migration.Stage != Aborted {
		t.Fatalf("release through normal abort: %+v %v", aborted, err)
	}

	kv.beforeRevision = func() {
		if _, err := store.ApplyStickyGeometry(ctx, plan); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Begin(ctx, source, other, otherMove); !errors.Is(err, ErrConflict) {
		t.Fatalf("offload prepared under previous geometry committed after publication: %v", err)
	}
	if row := storedRecord(t, store, other.Authority.Entity); row.Revision != other.Revision || row.Migration != nil {
		t.Fatalf("stale offload left canonical intent: %+v", row)
	}
	proof, err := store.InspectMigration(ctx, other.Authority.Entity, otherMove.ID)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale Begin consumed its ID: %+v %v", proof, err)
	}
}

func TestStickyBoundaryOffloadReleasesOnCommitAndIncarnationRecovery(t *testing.T) {
	for _, terminal := range []string{"commit", "recover"} {
		t.Run(terminal, func(t *testing.T) {
			ctx := context.Background()
			kv := authoritykv.NewMemory()
			store, west, east := openStickyBoundaryFixture(t, kv)
			source, target := memberIdentity(west), memberIdentity(east)
			row := createAt(t, store, source, 8)
			move := Migration{ID: OffloadMigrationID(terminal), Target: target, TargetCell: east.Cell,
				GeometryVersion: 1, Destination: row.State}
			current, err := store.Begin(ctx, source, row, move)
			if err != nil {
				t.Fatal(err)
			}
			if terminal == "commit" {
				for _, next := range []Stage{Frozen, Transferring, TargetReady, Committed} {
					actor := source
					if next == TargetReady {
						actor = target
					}
					current = advance(t, store, actor, row.Authority.Entity, move.ID, next)
				}
			} else {
				west.Incarnation = "new-west"
				if err := store.Attach(ctx, west); err != nil {
					t.Fatal(err)
				}
				current, err = store.Recover(ctx, memberIdentity(west), row.Authority.Entity)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, found, err := kv.Get(ctx, store.stickyOffloadKey()); err != nil || found {
				t.Fatalf("terminal outcome did not atomically release slot: %t %v", found, err)
			}
			if _, err := store.ApplyStickyGeometry(ctx, stickyBoundaryPlan()); err != nil {
				t.Fatal(err)
			}
			if got := storedRecord(t, store, row.Authority.Entity); !reflect.DeepEqual(got, current) {
				t.Fatalf("post-terminal publication changed an entity: %+v", got)
			}
			proof, err := store.InspectMigration(ctx, row.Authority.Entity, move.ID)
			if err != nil || proof.Evidence != MigrationEvidenceTerminal {
				t.Fatalf("old terminal evidence unavailable under new geometry: %+v %v", proof, err)
			}
		})
	}
}

func TestStickyBoundaryRejectsOwnerChangeAndFencesMemberRestart(t *testing.T) {
	ctx := context.Background()
	kv := &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()}
	store, west, _ := openStickyBoundaryFixture(t, kv)
	plan := stickyBoundaryPlan()
	malformed := stickyBoundaryPlan()
	malformed.Assignments[1].Bounds.Min.X++
	if _, err := store.ApplyStickyGeometry(ctx, malformed); !errors.Is(err, ErrConflict) {
		t.Fatalf("boundary edit allowed a coverage hole: %v", err)
	}
	differentOwner := stickyBoundaryPlan()
	differentOwner.Assignments[0].Node = "other"
	if _, err := store.ApplyStickyGeometry(ctx, differentOwner); !errors.Is(err, ErrConflict) {
		t.Fatalf("boundary edit included owner reassignment: %v", err)
	}
	kv.beforePlain = func() {
		west.Incarnation = "restarted-during-publish"
		if err := store.Attach(ctx, west); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ApplyStickyGeometry(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatalf("publication ignored changed member incarnation: %v", err)
	}
	assertTopologyVersion(t, store, 1)
	if _, err := store.ApplyStickyGeometry(ctx, plan); err != nil {
		t.Fatalf("re-sampled active membership did not publish: %v", err)
	}
}

func TestStickyBoundaryCannotOpenExistingPlacementModes(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	if _, err := OpenStickyTopology(ctx, kv, "fixed", stickyBoundaryShape()); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopologyWithStandbys(ctx, kv, "standby", stickyBoundaryShape(),
		[]mesh.Standby{{Node: "reserve", Cell: "west"}}); err != nil {
		t.Fatal(err)
	}
	store, _, _ := setupTopology(t, kv)
	if _, err := store.ApplyStickyGeometry(ctx, stickyBoundaryPlan()); !errors.Is(err, ErrStickyFixedLayout) {
		t.Fatalf("default handle changed geometry through sticky API: %v", err)
	}
	for _, namespace := range []string{"fixed", "standby", "test/world"} {
		if _, err := OpenStickyGeometryTopology(ctx, kv, namespace, stickyBoundaryShape()); !errors.Is(err, ErrPlacementMode) {
			t.Fatalf("boundary marker adopted existing mode %s: %v", namespace, err)
		}
	}
}

func TestNativeStickyBoundaryRecoversLostPublicationWithoutEntityRewrite(t *testing.T) {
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
	namespace := "native-sticky-boundary-" + suffix
	store, err := OpenStickyGeometryTopology(ctx, backend, namespace, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureEventDeadlineWorkIndex(ctx, 0); err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "native-sticky-west")
	east := testMember("two", "east", "native-sticky-east")
	attachStickyTestMember(t, ctx, kv, store, west, 30)
	attachStickyTestMember(t, ctx, kv, store, east, 30)
	row := addTimer(t, store, memberIdentity(west), createAt(t, store, memberIdentity(west), 8))
	mode, _, err := kv.Get(ctx, store.placementModeKey())
	if err != nil || mode.Revision != store.placementWriteFence.Revision {
		t.Fatalf("read pinned mode marker: %+v %v", mode, err)
	}
	plan := stickyBoundaryPlan()
	backend.dropAfter = store.topologyReceiptKey(plan.ID)
	proposed, err := store.ApplyStickyGeometry(ctx, plan)
	if err != nil || proposed.EffectiveGeometryVersion() != 2 || backend.dropAfter != "" {
		t.Fatalf("lost publication reply could not recover from receipt: %+v %v", proposed, err)
	}
	boot, err := OpenStickyGeometryTopology(ctx, kv, namespace, stickyBoundaryShape())
	if err != nil || boot.placementWriteFence.Revision != mode.Revision {
		t.Fatalf("worker could not reopen the pinned mode: %+v %v", boot, err)
	}
	canonical, placement, err := boot.GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || placement.Cell != "east" || placement.TopologyRevision <= mode.Revision || !reflect.DeepEqual(canonical, row) {
		t.Fatalf("authority and timers were rewritten with boundary publication: %+v %+v %v", canonical, placement, err)
	}
	if _, err := boot.Commit(ctx, memberIdentity(west), canonical, Update{State: moving(canonical.State, 9), Timers: canonical.Timers}); err != nil {
		t.Fatalf("current authority could not operate across the new boundary: %v", err)
	}
}

type stickyBoundaryTestKV struct {
	*authoritykv.Memory
	watchPublication bool
	writes           []authoritykv.Write
	beforePlain      func()
	beforeRevision   func()
}

func (k *stickyBoundaryTestKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if hook := k.beforePlain; hook != nil {
		k.beforePlain = nil
		hook()
	}
	if k.watchPublication {
		k.writes = append(k.writes, writes...)
	}
	return k.Memory.Transact(ctx, checks, writes)
}

func (k *stickyBoundaryTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if hook := k.beforeRevision; hook != nil {
		k.beforeRevision = nil
		hook()
	}
	return k.Memory.TransactRevision(ctx, checks, writes)
}

func (k *stickyBoundaryTestKV) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	if k.watchPublication {
		return nil, errors.New("geometry publication attempted a prefix scan")
	}
	return k.Memory.List(ctx, prefix)
}
