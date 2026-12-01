package authority

import (
	"context"
	"encoding/binary"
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

func TestNativePageGuardMotionMigrationAndUnknownOutcome(t *testing.T) {
	for name, open := range map[string]func(context.Context, authoritykv.Store, string, mesh.Topology) (*Store, error){
		"wire-v1": OpenStickyMotionPageGuardTopology,
		"wire-v2": OpenStickyMotionPageGuardTopologyV2,
		"wire-v2-wide": func(ctx context.Context, kv authoritykv.Store, namespace string, layout mesh.Topology) (*Store, error) {
			return OpenStickyMotionPageGuardTopologyV2Wide(ctx, kv, namespace, layout, nil)
		},
		"wire-v3-lossless": func(ctx context.Context, kv authoritykv.Store, namespace string, layout mesh.Topology) (*Store, error) {
			return OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, namespace, layout, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			testNativePageGuardMotionMigrationAndUnknownOutcome(t, os.Getenv("DWE_TEST_ETCD"), open)
		})
	}
}

func TestNativeRelativeMotionMigrationAndUnknownOutcome(t *testing.T) {
	if testing.Short() {
		t.Skip("requires native etcd voters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	endpoints := startNativeColdGuardVoters(t, ctx)
	testNativePageGuardMotionMigrationAndUnknownOutcome(t, endpoints[0],
		func(ctx context.Context, kv authoritykv.Store, namespace string, layout mesh.Topology) (*Store, error) {
			return OpenStickyMotionPageGuardTopologyWideWithRelativePages(ctx, kv, namespace, layout, nil)
		})
}

func testNativePageGuardMotionMigrationAndUnknownOutcome(t *testing.T, endpoint string,
	open func(context.Context, authoritykv.Store, string, mesh.Topology) (*Store, error),
) {
	t.Helper()
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	namespace, shape := "native-page-guards-"+suffix, stickyBoundaryShape()
	backend := &nativeMotionPageKV{Etcd: kv}
	store, err := open(ctx, backend, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	control, err := OpenExistingMotionPageTopology(ctx, kv, namespace)
	if err != nil || control.motionPages.baseGuardPrefix == "" || control.motionPages.pageWidth != store.motionPages.pageWidth {
		t.Fatalf("reopened writer does not maintain page guards: %v", err)
	}
	if _, err := OpenStickyMotionPageTopology(ctx, kv, namespace, shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("legacy compact writer admitted to guarded namespace: %v", err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "guard-west"), testMember("two", "east", "guard-east")
	for _, member := range []mesh.Member{west, east} {
		if err := control.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(west), memberIdentity(east)
	first, err := store.Create(ctx, source, entity.Spec{
		Kind: "guarded-mover", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte("1")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	second := createMover(t, store, source, 3)
	for range 141 {
		createMover(t, store, source, 4)
	}
	id := first.Authority.Entity
	page := store.motionPages.pageKey(source.Node, id)
	backend.pageKey = page
	read := func() (*MotionWriter, []Record) {
		t.Helper()
		result, topology, _, err := index.ListForCompactMotionBaseHints(ctx, source)
		if err != nil || topology == nil {
			t.Fatalf("live compact sample: records=%d, error=%v", len(result.Records), err)
		}
		_, writer, err := topology.Topology(ctx, true)
		if err != nil || writer == nil {
			t.Fatalf("guarded sample writer: %v", err)
		}
		return writer, result.Records
	}
	guard := func(owner mesh.Identity, id foundation.EntityID) int64 {
		t.Helper()
		row, ok, err := kv.Get(ctx, store.motionPages.baseGuardKey(owner.Node, id))
		if !ok || err != nil {
			t.Fatalf("page guard missing for %s/%d: %v", owner.Node, id, err)
		}
		return row.Revision
	}
	writer, rows := read()
	now, step := time.Now().UTC(), time.Millisecond
	relative := store.motionPages.relativeBounds != nil
	if relative {
		step = mesh.RelativeMotionPageStep
	}
	var proof MotionVelocityProof
	updated, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, step, func(got foundation.EntityID, stored MotionVelocityProof) {
		if got == id {
			proof = stored
		}
	})
	wantPages := (len(rows) + store.motionPages.pageWidth - 1) / store.motionPages.pageWidth
	if !applied || err != nil || len(updated) != 143 || len(backend.lastWrites) != wantPages {
		t.Fatalf("real etcd large batch: applied=%t rows=%d writes=%d error=%v", applied, len(updated), len(backend.lastWrites), err)
	}
	for i, row := range updated {
		if row.Revision != updated[0].Revision || row.State.Version != rows[i].State.Version+1 {
			t.Fatalf("non-atomic motion row %d: %+v", i, row)
		}
	}
	beforeGuard := guard(source, id)
	staleWriter, stale := read()
	key := commandKey("guarded-input", "guarded input with an acknowledged motion proof")
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	current, err := store.CommitGuardedVelocityFromMotionProof(ctx, source, west.Cell, key, command,
		entity.PublicUintCondition{Kind: first.State.Kind, Key: "health", NonZero: true}, proof)
	if err != nil || guard(source, id) != current.Revision || current.Revision <= beforeGuard {
		t.Fatalf("proof-backed velocity did not advance the guard in its commit: %+v %v", current, err)
	}
	if result, used, err := staleWriter.TryCommitPageGuarded(ctx, stale, now, step, nil); used || err != nil || result != nil {
		t.Fatalf("stale guarded sample applied after a proof-backed command: %t %v", used, err)
	}
	if hit, err := control.LookupReceipt(ctx, id, key); !hit || err != nil {
		t.Fatalf("velocity receipt missing: %t %v", hit, err)
	}

	beforeMigration, oldRows := read()
	if relative {
		if _, used, err := beforeMigration.TryCommitPageGuarded(ctx, oldRows, now, step, nil); !used || err != nil {
			t.Fatalf("unable to establish relative position after the input's base write: %t %v", used, err)
		}
		physical, found, err := kv.Get(ctx, page)
		if err != nil || !found || len(physical.Data) < 4 || binary.BigEndian.Uint32(physical.Data) != motionPageReplayV5 {
			t.Fatalf("expected actual V5 physical write before migration: found=%t err=%v", found, err)
		}
		current = storedRecord(t, control, id)
		beforeMigration, oldRows = read()
	}
	request := Migration{ID: OffloadMigrationID("guarded-page-handoff"), Target: target, TargetCell: east.Cell,
		GeometryVersion: 1, Destination: current.State}
	if _, err := control.Begin(ctx, source, current, request); err != nil {
		t.Fatal(err)
	}
	advance(t, control, source, id, request.ID, Frozen)
	advance(t, control, source, id, request.ID, Transferring)
	advance(t, control, target, id, request.ID, TargetReady)
	advance(t, control, source, id, request.ID, Committing)
	moved := advance(t, control, target, id, request.ID, Committed)
	if moved.Authority.Epoch != current.Authority.Epoch+1 || moved.Fencing == current.Fencing ||
		guard(source, id) != moved.Revision || guard(target, id) != moved.Revision ||
		!reflect.DeepEqual(moved.State, current.State) {
		t.Fatalf("migration did not advance the source and target page guards atomically: %+v", moved)
	}
	if result, used, err := beforeMigration.TryCommitPageGuarded(ctx, oldRows, now, step, nil); used || err != nil || result != nil {
		t.Fatalf("stale source page wrote after handoff: %t %v", used, err)
	}

	writer, rows = read()
	if slices.ContainsFunc(rows, func(row Record) bool { return row.Authority.Entity == id }) {
		t.Fatal("source work inventory retained the migrated row")
	}
	before := storedRecord(t, control, second.Authority.Entity)
	backend.losePageACK = true
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, step, nil); used || result != nil || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost page acknowledgement: applied=%t error=%v", used, err)
	}
	after := storedRecord(t, control, second.Authority.Entity)
	if after.Revision != backend.lostAt || after.State.Version != before.State.Version+1 {
		t.Fatalf("unknown write did not apply exactly once: before=%+v after=%+v", before, after)
	}
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, step, nil); used || result != nil || err != nil {
		t.Fatalf("same stale cohort applied after lost ACK: %t %v", used, err)
	}
	if got := storedRecord(t, control, second.Authority.Entity); !reflect.DeepEqual(got, after) {
		t.Fatalf("replayed unknown motion changed the record: %+v", got)
	}

	writer, rows = read()
	timer := Timer{ID: "late-timer", At: now.Add(time.Hour),
		Command: entity.Command{Target: second.Authority.Entity, Kind: entity.SetVelocity}}
	scheduled, err := control.Commit(ctx, source, after, Update{State: after.State, Timers: []Timer{timer}})
	if err != nil || guard(source, second.Authority.Entity) != scheduled.Revision {
		t.Fatalf("timer did not advance the guard with its base write: %+v %v", scheduled, err)
	}
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, step, nil); used || result != nil || err != nil {
		t.Fatalf("old sample stepped over a newer timer: %t %v", used, err)
	}
	deleted, err := control.Commit(ctx, source, scheduled, Update{State: scheduled.State, Deleted: true})
	if err != nil || !deleted.Deleted || guard(source, second.Authority.Entity) != deleted.Revision {
		t.Fatalf("delete did not advance the guard with its tombstone: %+v %v", deleted, err)
	}
}
