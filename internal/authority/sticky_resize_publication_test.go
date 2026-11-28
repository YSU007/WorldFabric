package authority

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type stickyResizePublicationKV struct {
	*stickyBoundaryTestKV
	watchPrefix string
	afterPage   func()
	watchSlot   string
	afterGuards func()
	pageLimit   int
}

func (k *stickyResizePublicationKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	values, err := k.Memory.GetMany(ctx, keys)
	if hook := k.afterGuards; hook != nil && err == nil && slices.Contains(keys, k.watchSlot) {
		k.afterGuards = nil
		hook()
	}
	return values, err
}

func (k *stickyResizePublicationKV) ReadPage(ctx context.Context, prefix, after string, limit int) ([]authoritykv.Value, bool, error) {
	rows, more, err := authoritykv.ReadPage(ctx, k.Memory, prefix, after, limit)
	if prefix == k.watchPrefix {
		k.pageLimit = limit
		if hook := k.afterPage; hook != nil && err == nil {
			k.afterPage = nil
			hook()
		}
	}
	return rows, more, err
}

func stickyResizeFixture(t *testing.T, indexed bool) (*Store, *stickyResizePublicationKV, mesh.Member, mesh.Member) {
	t.Helper()
	ctx := context.Background()
	kv := &stickyResizePublicationKV{stickyBoundaryTestKV: &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyResizeTopology(ctx, kv, "sticky-resize-publication", stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if indexed {
		if _, err := store.EnsureWorkIndex(ctx); err != nil {
			t.Fatal(err)
		}
	}
	west := testMember("one", "west", "resize-west")
	east := testMember("two", "east", "resize-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	return store, kv, west, testMember("three", "middle", "resize-middle")
}

func stickyResizeSplit() mesh.TopologyPlan {
	original := stickyBoundaryShape().Assignments
	middle := mesh.Assignment{Cell: "middle", Node: "three", Zone: "z3", Bounds: original[0].Bounds}
	middle.Bounds.Min.X = 6
	original[0].Bounds.Max.X = 6
	return mesh.TopologyPlan{ID: "sticky-split-test", ExpectedVersion: 1, Assignments: append(original, middle)}
}

func stickyResizeMerge() mesh.TopologyPlan {
	return mesh.TopologyPlan{ID: "sticky-merge-test", ExpectedVersion: 2, Assignments: stickyBoundaryShape().Assignments}
}

func admitStickyResizeMember(t *testing.T, store *Store, member mesh.Member) {
	t.Helper()
	ctx := context.Background()
	if _, err := store.AddNode(ctx, mesh.NodeAddRequest{Node: member.Node, Cell: member.Cell, Zone: "z3"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
}

func TestStickyResizePublicationRequiresLiveAdmittedSplitOwner(t *testing.T) {
	ctx := context.Background()
	store, kv, west, middle := stickyResizeFixture(t, true)
	row := addTimer(t, store, memberIdentity(west), createAt(t, store, memberIdentity(west), 8))
	key := store.recordKey(row.Authority.Entity)
	before, _, err := kv.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Attach(ctx, middle); err != nil {
		t.Fatal(err)
	}
	plan := stickyResizeSplit()
	if _, err := store.ApplyStickyGeometry(ctx, plan); !errors.Is(err, ErrFenced) {
		t.Fatalf("attached unadmitted owner published split: %v", err)
	}
	if err := store.Detach(ctx, memberIdentity(middle)); err != nil {
		t.Fatal(err)
	}
	middle.Incarnation = "resize-middle-admitted"
	admitStickyResizeMember(t, store, middle)
	wrongZone := stickyResizeSplit()
	wrongZone.Assignments[2].Zone = "different-zone"
	if _, err := store.ApplyStickyGeometry(ctx, wrongZone); !errors.Is(err, ErrFenced) {
		t.Fatalf("incorrect admission zone published split: %v", err)
	}
	kv.beforePlain = func() {
		middle.Incarnation = "resize-middle-restarted"
		if err := store.Attach(ctx, middle); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ApplyStickyGeometry(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatalf("split ignored target member replacement: %v", err)
	}
	kv.watchPublication = true
	proposed, err := store.ApplyStickyGeometry(ctx, plan)
	kv.watchPublication = false
	if err != nil || proposed.Version != 2 || proposed.GeometryVersion != 2 || len(kv.writes) != 2 ||
		kv.writes[0].Key != store.topologyKey() || kv.writes[1].Key != store.topologyReceiptKey(plan.ID) {
		t.Fatalf("split = %+v writes %v err %v", proposed, kv.writes, err)
	}
	after, _, err := kv.Get(ctx, key)
	if err != nil || before.Revision != after.Revision || !bytes.Equal(before.Data, after.Data) {
		t.Fatalf("existing authority bytes or revision changed: before=%+v after=%+v err=%v", before, after, err)
	}
	active, placement, err := store.GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || !reflect.DeepEqual(active, row) || placement.Cell != middle.Cell {
		t.Fatalf("split conflated ownership with placement: %+v %+v %v", active, placement, err)
	}
}

func TestStickyResizeMergeRequiresDrainedIndexedOwner(t *testing.T) {
	ctx := context.Background()
	store, kv, west, middle := stickyResizeFixture(t, true)
	admitStickyResizeMember(t, store, middle)
	split, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit())
	if err != nil {
		t.Fatal(err)
	}
	source, target := memberIdentity(middle), memberIdentity(west)
	row := addTimer(t, store, source, createAt(t, store, source, 8))
	merge := stickyResizeMerge()
	kv.watchPrefix = store.workPrefix(middle.Node)
	if _, err := store.ApplyStickyGeometry(ctx, merge); !errors.Is(err, ErrStickyMergeNotDrained) || kv.pageLimit != 1 {
		t.Fatalf("merge accepted live authority or missed bounded check: limit=%d err=%v", kv.pageLimit, err)
	}
	assertTopologyVersion(t, store, split.Version)
	move := Migration{ID: OffloadMigrationID("merge-drain"), Target: target, TargetCell: west.Cell,
		GeometryVersion: split.GeometryVersion, Destination: row.State}
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	for _, next := range []Stage{Frozen, Transferring, TargetReady, Committed} {
		actor := source
		if next == TargetReady {
			actor = target
		}
		row = advance(t, store, actor, row.Authority.Entity, move.ID, next)
	}
	if row.Authority.Node != target.Node || len(row.Timers) != 1 {
		t.Fatalf("offload lost ownership or timer: %+v", row)
	}
	if err := store.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
	kv.watchPublication = true
	merged, err := store.ApplyStickyGeometry(ctx, merge)
	kv.watchPublication = false
	if err != nil || merged.Version != 3 || merged.GeometryVersion != 3 || len(kv.writes) != 2 {
		t.Fatalf("detached and drained owner was not removable by metadata-only CAS: %+v writes=%v err=%v", merged, kv.writes, err)
	}
	if got := storedRecord(t, store, row.Authority.Entity); !reflect.DeepEqual(got, row) {
		t.Fatalf("merge changed offloaded authority: before=%+v after=%+v", row, got)
	}
	admission, err := store.NodeAdmission(ctx, middle.Node)
	if err != nil || admission.Retired || admission.Cell != middle.Cell {
		t.Fatalf("merge changed owner admission: %+v %v", admission, err)
	}
	if replay, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit()); err != nil || !reflect.DeepEqual(replay, split) {
		t.Fatalf("historical split required its target membership after merge: %+v %v", replay, err)
	}
	if replay, err := store.ApplyStickyGeometry(ctx, merge); err != nil || !reflect.DeepEqual(replay, merged) {
		t.Fatalf("merge receipt did not replay: %+v %v", replay, err)
	}
}

func TestStickyResizeMergeRequiresReadyWorkSchema(t *testing.T) {
	ctx := context.Background()
	store, kv, _, middle := stickyResizeFixture(t, false)
	admitStickyResizeMember(t, store, middle)
	if _, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit()); err != nil {
		t.Fatal(err)
	}
	kv.watchPrefix = store.workPrefix(middle.Node)
	if _, err := store.ApplyStickyGeometry(ctx, stickyResizeMerge()); !errors.Is(err, ErrWorkIndexRequired) || kv.pageLimit != 0 {
		t.Fatalf("empty prefix without ready index could prove drainage: limit=%d err=%v", kv.pageLimit, err)
	}
	assertTopologyVersion(t, store, 2)
}

func TestStickyResizeMergeFencesRacesAfterBoundedEmptyProof(t *testing.T) {
	ctx := context.Background()
	for _, scenario := range []string{"create", "completed-offload", "schema"} {
		t.Run(scenario, func(t *testing.T) {
			store, kv, west, middle := stickyResizeFixture(t, true)
			admitStickyResizeMember(t, store, middle)
			split, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit())
			if err != nil {
				t.Fatal(err)
			}
			owner := memberIdentity(west)
			existing := createAt(t, store, owner, 5)
			kv.watchPrefix = store.workPrefix(middle.Node)
			kv.afterPage = func() {
				switch scenario {
				case "create":
					createAt(t, store, memberIdentity(middle), 8)
				case "completed-offload":
					target := memberIdentity(middle)
					move := Migration{ID: OffloadMigrationID("race-drain"), Target: target, TargetCell: middle.Cell,
						GeometryVersion: split.GeometryVersion, Destination: existing.State}
					if _, err := store.Begin(ctx, owner, existing, move); err != nil {
						t.Fatal(err)
					}
					for _, next := range []Stage{Frozen, Transferring, TargetReady, Committed} {
						actor := owner
						if next == TargetReady {
							actor = target
						}
						advance(t, store, actor, existing.Authority.Entity, move.ID, next)
					}
				case "schema":
					key := store.workSchemaKey()
					check, err := store.checkAt(ctx, key)
					if err != nil {
						t.Fatal(err)
					}
					ok, err := kv.Transact(ctx, []authoritykv.Check{check},
						[]authoritykv.Write{{Key: key, Data: []byte{workSchemaRebuild}}})
					if err != nil || !ok {
						t.Fatalf("inject start of schema rebuild: %t %v", ok, err)
					}
				}
			}
			merge := stickyResizeMerge()
			if _, err := store.ApplyStickyGeometry(ctx, merge); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale proof published merge after %s: %v", scenario, err)
			}
			assertTopologyVersion(t, store, split.Version)
			if _, found, err := kv.Get(ctx, store.topologyReceiptKey(merge.ID)); found || err != nil {
				t.Fatalf("stale proof wrote a receipt: %t %v", found, err)
			}
			if _, found, err := kv.Get(ctx, store.stickyOffloadKey()); found || err != nil {
				t.Fatalf("test did not leave the offload slot empty: %t %v", found, err)
			}
			if scenario == "completed-offload" {
				got := storedRecord(t, store, existing.Authority.Entity)
				if got.Authority.Node != middle.Node || got.Authority.Epoch != existing.Authority.Epoch+1 {
					t.Fatalf("test did not move ownership with the offload slot absent: %+v", got)
				}
			}
		})
	}
}

func TestStickyResizeMergeFencesOffloadStartedBetweenGuardsAndEmptyRead(t *testing.T) {
	ctx := context.Background()
	store, kv, west, middle := stickyResizeFixture(t, true)
	admitStickyResizeMember(t, store, middle)
	split, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit())
	if err != nil {
		t.Fatal(err)
	}
	owner, target := memberIdentity(west), memberIdentity(middle)
	row := createAt(t, store, owner, 5)
	move := Migration{ID: OffloadMigrationID("split-slot-and-barrier"), Target: target, TargetCell: middle.Cell,
		GeometryVersion: split.GeometryVersion, Destination: row.State}
	kv.watchSlot = store.stickyOffloadKey()
	kv.afterGuards = func() {
		if _, err := store.Begin(ctx, owner, row, move); err != nil {
			t.Fatal(err)
		}
	}
	kv.watchPrefix = store.workPrefix(middle.Node)
	kv.afterPage = func() {
		for _, phase := range []Stage{Frozen, Transferring, TargetReady, Committed} {
			actor := owner
			if phase == TargetReady {
				actor = target
			}
			advance(t, store, actor, row.Authority.Entity, move.ID, phase)
		}
	}
	if _, err := store.ApplyStickyGeometry(ctx, stickyResizeMerge()); !errors.Is(err, ErrConflict) {
		t.Fatalf("offload during proof allowed removing its committed target: %v", err)
	}
	assertTopologyVersion(t, store, split.Version)
	got := storedRecord(t, store, row.Authority.Entity)
	if got.Authority.Node != middle.Node || got.Authority.Epoch != row.Authority.Epoch+1 {
		t.Fatalf("injection did not install a new target authority: %+v", got)
	}
	if _, found, err := kv.Get(ctx, store.stickyOffloadKey()); found || err != nil {
		t.Fatalf("injection did not return the slot to empty: found %t, error %v", found, err)
	}
}
