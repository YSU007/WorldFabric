package authority

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestGuardedVelocityBatchMatchesScalarBytes(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	batch, owner, _ := setupTopology(t, kv)
	enter := createGuardedBatchEntity(t, batch, owner, 2, 0, "1")
	stop := createGuardedBatchEntity(t, batch, owner, 3, 5, "1")
	noop := addTimer(t, batch, owner, createGuardedBatchEntity(t, batch, owner, 4, 5, "1"))
	scalar := cloneGuardedBatchFixture(t, batch)
	operations := []GuardedVelocityBatchOperation{
		guardedBatchOperation(enter, 3, "start"),
		guardedBatchOperation(stop, 0, "stop"),
		guardedBatchOperation(noop, 5, "noop"),
	}
	for _, operation := range operations {
		if _, replayed, err := scalar.CommitGuardedLocalVelocity(ctx, owner, "west",
			operation.Key, operation.Command, operation.Condition); err != nil || replayed {
			t.Fatalf("scalar commit replayed=%t err=%v", replayed, err)
		}
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	results, err := batch.CommitGuardedVelocityBatch(ctx, owner, "west", operations)
	if err != nil || len(results) != len(operations) {
		t.Fatalf("batch results=%d err=%v", len(results), err)
	}
	assertReadCounts(t, kv, 1, 1)
	revision := results[0].Record.Revision
	if revision <= noop.Revision {
		t.Fatalf("missing batch write revision %d", revision)
	}
	for i, result := range results {
		if result.Err != nil || result.Replayed || result.Record.Revision != revision ||
			result.Record.State.Velocity != operations[i].Command.Vector {
			t.Fatalf("operation %d result=%+v", i, result)
		}
	}
	if results[2].Record.State.Version != noop.State.Version || !reflect.DeepEqual(results[2].Record.Timers, noop.Timers) {
		t.Fatal("no-op command changed version or timer")
	}
	for _, moved := range []Record{enter, stop} {
		key := batch.workKey(owner.Node, moved.Authority.Entity)
		value, found, err := kv.Memory.Get(ctx, key)
		if err != nil || !found || value.Revision != revision {
			t.Fatalf("work marker is outside the command commit: %+v found=%t err=%v", value, found, err)
		}
	}
	got, err := kv.Memory.List(ctx, batch.prefix)
	if err != nil {
		t.Fatal(err)
	}
	want, err := scalar.kv.List(ctx, scalar.prefix)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(got, want, func(a, b authoritykv.Value) bool {
		return a.Key == b.Key && a.LeaseID == b.LeaseID && bytes.Equal(a.Data, b.Data)
	}) {
		t.Fatal("durable records, work markers or receipt bytes differ from scalar")
	}
}

func TestGuardedVelocityBatchKeepsCommandPrecedence(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, owner, remote := setupTopology(t, kv)
	operations := []GuardedVelocityBatchOperation{
		guardedBatchOperation(createGuardedBatchEntity(t, store, owner, 2, 0, "1"), 1, "replay"),
		guardedBatchOperation(createGuardedBatchEntity(t, store, owner, 3, 0, "1"), 1, "condition-first"),
		guardedBatchOperation(createGuardedBatchEntity(t, store, owner, 4, 0, "1"), 1, "colliding-receipt"),
		guardedBatchOperation(createGuardedBatchEntity(t, store, remote, 12, 0, "1"), 1, "route"),
		guardedBatchOperation(createGuardedBatchEntity(t, store, owner, 5, 0, "1"), 1, "valid"),
		guardedBatchOperation(createGuardedBatchEntity(t, store, owner, 6, 0, "1"), 1, "invalid"),
	}
	for _, operation := range operations[:3] {
		if _, _, err := store.CommitGuardedLocalVelocity(ctx, owner, "west", operation.Key, operation.Command, operation.Condition); err != nil {
			t.Fatal(err)
		}
	}
	dead := storedRecord(t, store, operations[1].Command.Target)
	state, err := entity.Restore(dead.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: dead.State.ID, Kind: entity.SetComponent,
		Key: "health", Component: entity.Component{Public: true, Data: []byte("0")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, owner, dead, Update{State: state.Snapshot()}); err != nil {
		t.Fatal(err)
	}
	operations[0].Command.ExpectedVersion = 1 // An old version cannot suppress an already committed receipt.
	for _, i := range []int{1, 2} {
		operation := &operations[i]
		operation.Key = commandKey(operation.Key.ID, "different digest")
	}
	operations[5].Condition.Key = ""
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	results, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", operations)
	if err != nil || len(results) != len(operations) {
		t.Fatalf("batch results=%d err=%v", len(results), err)
	}
	assertReadCounts(t, kv, 1, 1)
	want := []error{nil, entity.ErrZeroPublicUint, ErrOperationConflict, ErrStaleRoute, nil, entity.ErrInvalid}
	for i, result := range results {
		if !errors.Is(result.Err, want[i]) || (i == 0) != result.Replayed {
			t.Fatalf("operation %d result=%+v want=%v", i, result, want[i])
		}
	}
	if found, err := store.LookupReceipt(ctx, operations[4].Command.Target, operations[4].Key); err != nil || !found {
		t.Fatalf("independent valid operation receipt=%t err=%v", found, err)
	}
	for _, i := range []int{3, 5} {
		if found, err := store.LookupReceipt(ctx, operations[i].Command.Target, operations[i].Key); err != nil || found {
			t.Fatalf("rejected row %d wrote a receipt: found=%t err=%v", i, found, err)
		}
	}
}

func TestGuardedVelocityBatchCompareFailureAppliesNothing(t *testing.T) {
	ctx := context.Background()
	for _, competing := range []string{"record", "member", "topology", "receipt"} {
		t.Run(competing, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			store, owner, _ := setupTopology(t, kv)
			a := createGuardedBatchEntity(t, store, owner, 2, 0, "1")
			b := createGuardedBatchEntity(t, store, owner, 3, 0, "1")
			operations := []GuardedVelocityBatchOperation{
				guardedBatchOperation(a, 1, "a"), guardedBatchOperation(b, 1, "b"),
			}
			kv.before = func() {
				key := map[string]string{
					"record": store.recordKey(a.State.ID), "member": store.memberKey(owner.Node),
					"topology": store.topologyKey(), "receipt": store.receiptKey(a.State.ID, operations[0].Key.ID),
				}[competing]
				value, found, err := kv.Memory.Get(ctx, key)
				if err != nil || found == (competing == "receipt") {
					t.Fatalf("compare fixture key %s, found=%t err=%v", key, found, err)
				}
				if competing == "receipt" {
					value.Data = []byte(operations[0].Key.Digest) // Existing compatible legacy receipt.
				}
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: value.Data}}); err != nil || !ok {
					t.Fatalf("competing write %t, %v", ok, err)
				}
			}
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			results, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", operations)
			if err != ErrConflict || results != nil {
				t.Fatalf("known compare failure should publish no result: %+v, %v", results, err)
			}
			assertReadCounts(t, kv, 1, 1)
			if current := storedRecord(t, store, b.State.ID); current.Revision != b.Revision {
				t.Fatalf("unaffected row was committed on the failed CAS: %+v", current)
			}
			if found, err := store.LookupReceipt(ctx, operations[1].Command.Target, operations[1].Key); err != nil || found {
				t.Fatalf("partial receipt commit: found=%t err=%v", found, err)
			}
		})
	}
}

func TestGuardedVelocityBatchUnknownRequiresReceiptReconciliation(t *testing.T) {
	ctx := context.Background()
	for _, scenario := range []string{"lost-ack", "missing-revision"} {
		t.Run(scenario, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			store, owner, _ := setupTopology(t, kv)
			a := createGuardedBatchEntity(t, store, owner, 2, 0, "1")
			b := createGuardedBatchEntity(t, store, owner, 3, 0, "1")
			operations := []GuardedVelocityBatchOperation{
				guardedBatchOperation(a, 1, "a"), guardedBatchOperation(b, 2, "b"),
			}
			var committed int64
			kv.after = func(applied bool, revision int64, err error) (bool, int64, error) {
				if err != nil || !applied || revision <= b.Revision {
					t.Fatalf("fixture transaction did not commit: applied=%t revision=%d err=%v", applied, revision, err)
				}
				committed = revision
				if scenario == "missing-revision" {
					return true, 0, nil
				}
				return false, 0, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrTransactionLimit)
			}
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			results, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", operations)
			if !errors.Is(err, authoritykv.ErrResultUnknown) || errors.Is(err, ErrGuardedVelocityBatchLimit) || results != nil {
				t.Fatalf("unknown commit was treated as known: %+v, %v", results, err)
			}
			assertReadCounts(t, kv, 1, 1)
			for _, operation := range operations {
				current, replayed, err := store.ResolveCommand(ctx, operation.Command.Target, operation.Key)
				if err != nil || !replayed || current.Revision != committed || current.State.Version != 2 ||
					current.State.Velocity != operation.Command.Vector {
					t.Fatalf("receipt reconciliation did not witness the one write: %+v replayed=%t err=%v", current, replayed, err)
				}
			}
			assertReadCounts(t, kv, 3, 1)
		})
	}
}

func TestGuardedVelocityBatchOldJournalCannotAdvanceThroughSharedRevision(t *testing.T) {
	ctx := context.Background()
	store, owner, _ := setupTopology(t, authoritykv.NewMemory())
	before := createGuardedBatchEntity(t, store, owner, 2, 0, "1")
	solo := guardedBatchOperation(before, 1, "before")
	single, _, err := store.CommitGuardedLocalVelocity(ctx, owner, "west", solo.Key, solo.Command, solo.Condition)
	if err != nil {
		t.Fatal(err)
	}
	a := createGuardedBatchEntity(t, store, owner, 3, 0, "1")
	b := createGuardedBatchEntity(t, store, owner, 4, 0, "1")
	results, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", []GuardedVelocityBatchOperation{
		guardedBatchOperation(a, 1, "a"), guardedBatchOperation(b, 1, "b"),
	})
	if err != nil || len(results) != 2 || results[0].Err != nil || results[1].Err != nil ||
		results[0].Record.Revision != results[1].Record.Revision {
		t.Fatalf("expected two receipts in one store revision: %+v err=%v", results, err)
	}
	var seen []int64
	cursor, err := store.ReplayJournal(ctx, 0, func(entry JournalEntry) error {
		seen = append(seen, entry.Revision)
		return nil
	})
	if !errors.Is(err, ErrJournalDuplicateRevision) || cursor != single.Revision ||
		!slices.Equal(seen, []int64{single.Revision}) {
		t.Fatalf("old replay contract changed: cursor=%d revisions=%v err=%v", cursor, seen, err)
	}
}

type rejectedGuardedBatchKV struct {
	*handoffKV
	err error
}

func (kv rejectedGuardedBatchKV) TransactRevision(context.Context, []authoritykv.Check, []authoritykv.Write) (bool, int64, error) {
	kv.writes++
	return false, 0, kv.err
}

func TestGuardedVelocityBatchRejectsDuplicatesAndKnownLimits(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, owner, _ := setupTopology(t, kv)
	start := createGuardedBatchEntity(t, store, owner, 2, 0, "1")
	op := guardedBatchOperation(start, 1, "valid")
	group := []GuardedVelocityBatchOperation{op}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if got, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", []GuardedVelocityBatchOperation{op, op}); err != ErrGuardedVelocityBatchDuplicate || got != nil {
		t.Fatalf("duplicate entity results=%+v err=%v", got, err)
	}
	if got, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", make([]GuardedVelocityBatchOperation, MaxGuardedVelocityBatch+1)); err != ErrGuardedVelocityBatchLimit || got != nil {
		t.Fatalf("oversized group results=%+v err=%v", got, err)
	}
	store.kv = struct{ authoritykv.Store }{kv}
	if got, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", group); err != ErrGuardedVelocityBatchLimit || got != nil {
		t.Fatalf("unsupported backend results=%+v err=%v", got, err)
	}
	assertReadCounts(t, kv, 0, 0)
	store.kv, kv.batchError = kv, authoritykv.ErrReadLimit
	if got, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", group); err != ErrGuardedVelocityBatchLimit || got != nil {
		t.Fatalf("read limit results=%+v err=%v", got, err)
	}
	assertReadCounts(t, kv, 1, 0)
	kv.batchError = nil
	store.kv = rejectedGuardedBatchKV{handoffKV: kv, err: authoritykv.ErrTransactionLimit}
	if got, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", group); !errors.Is(err, ErrGuardedVelocityBatchLimit) ||
		!errors.Is(err, authoritykv.ErrTransactionLimit) || got != nil {
		t.Fatalf("write limit results=%+v err=%v", got, err)
	}
	assertReadCounts(t, kv, 2, 1)
}

func TestGuardedVelocityBatchWriteBudgetLeavesCanonicalUnchanged(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, owner, _ := setupTopology(t, kv)
	components := map[string]entity.Component{"health": {Public: true, Data: []byte("1")}}
	data := bytes.Repeat([]byte("x"), entity.MaxComponentBytes)
	for i := range 10 {
		components[fmt.Sprintf("private-%d", i)] = entity.Component{Data: data}
	}
	start, err := store.Create(ctx, owner, entity.Spec{
		Kind: "player", Position: foundation.Vec2{X: 2}, Components: components,
	})
	if err != nil {
		t.Fatal(err)
	}
	op := guardedBatchOperation(start, 1, "oversize")
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	if got, err := store.CommitGuardedVelocityBatch(ctx, owner, "west", []GuardedVelocityBatchOperation{op}); err != ErrGuardedVelocityBatchLimit || got != nil {
		t.Fatalf("write budget results=%+v err=%v", got, err)
	}
	assertReadCounts(t, kv, 1, 0)
	if current := storedRecord(t, store, start.State.ID); current.Revision != start.Revision {
		t.Fatal("oversized commit changed the entity")
	}
}

func createGuardedBatchEntity(t *testing.T, store *Store, owner mesh.Identity, x, velocity float64, health string) Record {
	t.Helper()
	record, err := store.Create(context.Background(), owner, entity.Spec{
		Kind: "player", Position: foundation.Vec2{X: x}, Velocity: foundation.Vec2{X: velocity},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte(health)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func guardedBatchOperation(record Record, vx float64, id string) GuardedVelocityBatchOperation {
	return GuardedVelocityBatchOperation{
		Key:       commandKey(id, "fixture-"+id),
		Command:   entity.Command{Target: record.State.ID, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: vx}},
		Condition: entity.PublicUintCondition{Kind: record.State.Kind, Key: "health", NonZero: vx != 0},
	}
}

func cloneGuardedBatchFixture(t *testing.T, store *Store) *Store {
	t.Helper()
	ctx := context.Background()
	values, err := store.kv.List(ctx, store.prefix)
	if err != nil {
		t.Fatal(err)
	}
	writes := make([]authoritykv.Write, 0, len(values))
	for _, value := range values {
		writes = append(writes, authoritykv.Write{Key: value.Key, Data: value.Data, LeaseID: value.LeaseID})
	}
	copy := authoritykv.NewMemory()
	if applied, err := copy.Transact(ctx, nil, writes); err != nil || !applied {
		t.Fatalf("clone fixture applied=%t err=%v", applied, err)
	}
	return &Store{kv: copy, prefix: store.prefix}
}
