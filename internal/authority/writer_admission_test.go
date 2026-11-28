package authority

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestPlacementWriteFenceRejectsStaleHandlesAndPreservesReads(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	const namespace = "placement-mode-variants"
	coupled, err := New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	rowKey := coupled.prefix + "fixture"
	write := []authoritykv.Write{{Key: rowKey, Data: []byte("payload")}}
	if applied, err := coupled.transact(ctx, nil, write); !applied || err != nil {
		t.Fatalf("default write with absent mode: %t %v", applied, err)
	}
	// Simulate a future privileged installer, including the compare for the
	// prior mode in the same transaction that writes its descriptor.
	descriptor := []byte("future-mode")
	if applied, err := coupled.transact(ctx, nil, []authoritykv.Write{{Key: coupled.placementModeKey(), Data: descriptor}}); !applied || err != nil {
		t.Fatalf("install marker: %t %v", applied, err)
	}
	mode, _, err := kv.Get(ctx, coupled.placementModeKey())
	if err != nil || mode.Revision <= 0 {
		t.Fatalf("marker revision: %+v %v", mode, err)
	}
	pinned, err := newStore(kv, namespace, mode.Revision)
	if err != nil {
		t.Fatal(err)
	}
	values := []authoritykv.ValueCheck{{Key: rowKey, Data: write[0].Data}}
	checkVariants := func(t *testing.T, store *Store, writable bool) {
		t.Helper()
		check := func(applied bool, err error) {
			t.Helper()
			if applied != writable || writable && err != nil || !writable && !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("write mode applied=%t expected writable=%t err=%v", applied, writable, err)
			}
		}
		check(store.transact(ctx, nil, write))
		for _, compare := range [][]authoritykv.ValueCheck{nil, values} {
			applied, revision, err := store.transactRevision(ctx, nil, compare, write)
			check(applied, err)
			if (revision > 0) != writable {
				t.Fatalf("write revision %d does not match applied=%t", revision, applied)
			}
		}
	}
	checkVariants(t, coupled, false)
	checkVariants(t, pinned, true)

	// Even an equivalent marker value creates a new exact generation.
	applied, err := kv.Transact(ctx, []authoritykv.Check{{Key: mode.Key, Revision: mode.Revision}},
		[]authoritykv.Write{{Key: mode.Key, Data: mode.Data}})
	if !applied || err != nil {
		t.Fatalf("rotate marker: %t %v", applied, err)
	}
	checkVariants(t, pinned, false)
	// The original backend still exposes its coherent read capabilities.
	scoped, ok := coupled.kv.(authoritykv.ScopedStore)
	if !ok {
		t.Fatal("writer fence hid coherent reads")
	}
	if rows, err := scoped.GetMany(ctx, []string{rowKey, mode.Key}); err != nil || len(rows) != 2 {
		t.Fatalf("coupled reader after mode switch: %+v %v", rows, err)
	}
}

func TestPlacementWriteFenceCoversPreparedMotionAndValueHandoff(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	store, source, target := setupTopology(t, kv)
	prepared, request, _ := prepareTickCommit(t, store, source, target, 2)
	if _, err := store.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); err != nil {
		t.Fatal(err)
	}
	mover := createMover(t, store, source, 2)
	writer, err := store.PrepareMotion(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	before, exists, err := kv.Get(ctx, store.recordKey(mover.Authority.Entity))
	if err != nil || !exists {
		t.Fatalf("capture motion input: %t %v", exists, err)
	}
	record := store.captureMotion(mover, before.Key)
	kv.before = func() {
		applied, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: store.placementModeKey(), Data: []byte("fixture")}})
		if !applied || err != nil {
			t.Fatalf("publish mode before pending CAS: %t %v", applied, err)
		}
	}
	if _, err := writer.Commit(ctx, []Record{record}, time.Now(), time.Second); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("motion admitted before mode change committed after it: %v", err)
	}
	if after := storedRecord(t, store, mover.Authority.Entity); after.Revision != mover.Revision {
		t.Fatalf("mode rejection changed motion input: %+v", after)
	}
	kv.reset()
	if _, err := store.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("active value handoff bypassed mode: %v", err)
	}
	if kv.valueAttempts != 1 {
		t.Fatalf("mode rejection fell through to another handoff attempt: %d", kv.valueAttempts)
	}
	for _, ref := range request.Moves {
		row := storedRecord(t, store, ref.Entity)
		if row.Migration.Stage != TargetReady || identity(row.Authority) != source {
			t.Fatalf("fenced handoff changed authority or stage: %+v", row)
		}
	}
}

func TestNativePlacementWriteModeKeepsLeasedMembershipAndMotionBudget(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx := context.Background()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	unique, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	namespace := Namespace("test", foundation.SpaceID("native-writer-mode-"+unique))
	coupled, err := New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	source := testMember("one", "west", "native-boot-a")
	target := testMember("two", "east", "native-boot-b")
	actor := memberIdentity(source)
	lease, err := kv.GrantLease(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	if err := coupled.AttachLeased(ctx, source, lease.ID); err != nil {
		t.Fatal(err)
	}
	if err := coupled.Attach(ctx, target); err != nil {
		t.Fatal(err)
	}
	if _, err := coupled.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, source.Node)); err != nil {
		t.Fatal(err)
	}
	for range MaxMotionBatch {
		createMover(t, coupled, actor, 2)
	}
	writer, rows := motionRows(t, coupled, actor)
	if len(rows) != MaxMotionBatch {
		t.Fatalf("motion budget fixture gained or lost rows: %d", len(rows))
	}
	written, err := writer.Commit(ctx, rows, time.Now(), time.Second)
	if err != nil || len(written) != len(rows) || written[0].Revision <= rows[0].Revision {
		t.Fatalf("existing maximum motion cohort failed with mode predicate: rows=%d err=%v", len(written), err)
	}
	if applied, err := coupled.transact(ctx, nil, []authoritykv.Write{{Key: coupled.placementModeKey(), Data: []byte("fixture")}}); !applied || err != nil {
		t.Fatalf("install native mode marker: %t %v", applied, err)
	}
	if err := coupled.AttachLeased(ctx, source, lease.ID); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("idempotent leased attach accepted stale writer mode: %v", err)
	}
	if err := coupled.Detach(ctx, actor); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("stale-mode detach affected the member: %v", err)
	}
	if err := coupled.Attach(ctx, testMember("spare", "west", "native-unadmitted")); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("new attachment bypassed marker: %v", err)
	}
	member, found, err := kv.Get(ctx, coupled.memberKey(source.Node))
	if err != nil || !found || member.LeaseID != lease.ID {
		t.Fatalf("rejected operations changed lease membership: %+v %t %v", member, found, err)
	}
	if _, err := coupled.Create(ctx, actor, entity.Spec{Kind: "subject", Position: foundation.Vec2{X: 3}}); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("coupled allocation bypassed marker: %v", err)
	}
	old, _, err := coupled.GetActivePlacement(ctx, written[0].Authority.Entity)
	if err != nil || old.Revision != written[0].Revision {
		t.Fatalf("old handle lost read access: %+v %v", old, err)
	}
	mode, _, err := kv.Get(ctx, coupled.placementModeKey())
	if err != nil || mode.Revision <= 0 {
		t.Fatalf("read native mode: %+v %v", mode, err)
	}
	pinned, err := newStore(kv, namespace, mode.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if err := pinned.AttachLeased(ctx, source, lease.ID); err != nil {
		t.Fatal(err)
	}
	updated, err := pinned.Commit(ctx, actor, old, Update{State: moving(old.State, 4)})
	if err != nil || updated.Revision <= old.Revision || updated.Authority != old.Authority {
		t.Fatalf("native pinned writer: %+v %v", updated, err)
	}
	t.Logf("existing motion cohort of %d rows committed with fence and leased member remained current", len(written))
}
