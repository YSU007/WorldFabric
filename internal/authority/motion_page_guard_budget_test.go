package authority

import (
	"context"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestV2PageGuardBudgetKeepsPageCohorts(t *testing.T) {
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixtureWithWire(t, true)
	const pageCount = 48
	for group := range pageCount {
		if _, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(group*motionPageWidth)); err != nil {
			t.Fatal(err)
		}
		createMover(t, store, actor, 2)
		createMover(t, store, actor, 2)
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 2*pageCount)
	now := time.Now()
	prefix := writer.FittingV2PageGuardedBatch(rows, nil, now, time.Second)
	if prefix != 92 {
		t.Fatalf("prefix used %d rows, want both rows from each of the 46 fitting pages", prefix)
	}
	attempts := backend.attempts
	for _, batch := range [][]Record{rows[:prefix], rows[prefix:]} {
		updated, applied, err := writer.TryCommitPageGuarded(ctx, batch, now, time.Second, nil)
		if err != nil || !applied || len(updated) != len(batch) || len(backend.writes) != len(batch)/2 ||
			len(backend.checks) != 3+len(batch) {
			t.Fatalf("guarded cohort exceeded the comparison or write budget: rows=%d checks=%d writes=%d applied=%t err=%v",
				len(updated), len(backend.checks), len(backend.writes), applied, err)
		}
	}
	if backend.attempts-attempts != 2 {
		t.Fatalf("expected exactly two submitted batches, got %d", backend.attempts-attempts)
	}
}

func TestWideMotionPageGuardBudgetUsesPhysicalWidth(t *testing.T) {
	ctx := context.Background()
	backend := &compactVelocityWitness{compactVelocityBackend: authoritykv.NewMemory()}
	store, err := OpenStickyMotionPageGuardTopologyV2Wide(ctx, backend, "wide-motion-budget", stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "wide-motion-budget-worker")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	const pageCount = 20
	for group := range pageCount {
		if _, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(group*WideMotionPageWidth)); err != nil {
			t.Fatal(err)
		}
		createMover(t, store, actor, 2)
		if _, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(group*WideMotionPageWidth+motionPageWidth)); err != nil {
			t.Fatal(err)
		}
		createMover(t, store, actor, 2)
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 2*pageCount)
	if split := writer.PageGuardBatchBoundary(rows[:3], rows[3].Authority.Entity); split != 2 {
		t.Fatalf("split a physical cohort at the legacy width: %d", split)
	}
	now := time.Now()
	prefix := writer.FittingV2PageGuardedBatch(rows, nil, now, time.Second)
	if prefix != 36 {
		t.Fatalf("prefix used %d rows, want both rows from each of the 18 fitting wide pages", prefix)
	}
	for _, batch := range [][]Record{rows[:prefix], rows[prefix:]} {
		updated, applied, err := writer.TryCommitPageGuarded(ctx, batch, now, time.Second, nil)
		if err != nil || !applied || len(updated) != len(batch) || len(backend.writes) != len(batch)/2 ||
			len(backend.checks) != 3+len(batch) {
			t.Fatalf("wide cohort counts: rows=%d checks=%d writes=%d applied=%t err=%v",
				len(updated), len(backend.checks), len(backend.writes), applied, err)
		}
	}
	inspect, err := OpenExistingMotionPageTopology(ctx, backend, "wide-motion-budget")
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		loaded, err := inspect.Get(ctx, row.Authority.Entity)
		if err != nil || loaded.State.Position.X != 3 || loaded.State.Version != row.State.Version+1 {
			t.Fatalf("reopened point read lost the wide page for %d: %+v %v", row.Authority.Entity, loaded, err)
		}
	}
}

func TestV2PageGuardBudgetCountsCommandBytes(t *testing.T) {
	t.Run("fixed", func(t *testing.T) { testV2PageGuardBudgetCountsCommandBytes(t, false) })
	t.Run("sampled wide", func(t *testing.T) { testV2PageGuardBudgetCountsCommandBytes(t, true) })
}

func testV2PageGuardBudgetCountsCommandBytes(t *testing.T, sampled bool) {
	t.Helper()
	ctx := context.Background()
	var store *Store
	var index *WorkIndex
	var actor mesh.Identity
	var backend *compactVelocityWitness
	width := motionPageWidth
	if sampled {
		store, index, actor, backend = openSampledWideBudgetFixture(t, authoritykv.NewMemory())
		width = WideMotionPageWidth
	} else {
		store, index, actor, backend = guardedMotionFixtureWithWire(t, true)
	}
	components := map[string]entity.Component{"health": {Data: []byte("1"), Public: true}}
	for i := range 5 {
		components[strconv.Itoa(i)] = entity.Component{Data: make([]byte, entity.MaxComponentBytes)}
	}
	var inputs []MotionVelocityInput
	for group := range 2 {
		if _, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(group*width)); err != nil {
			t.Fatal(err)
		}
		row, err := store.Create(ctx, actor, entity.Spec{Kind: "player",
			Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1}, Components: components})
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, MotionVelocityInput{
			Key:       commandKey("input", "large-payload"),
			Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
			Command:   entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1}},
		})
		createMover(t, store, actor, 2)
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 4)
	if sampled {
		writer.EnableSampledPageGuardBudget()
	}
	now := time.Now()
	prefix := writer.FittingV2PageGuardedBatch(rows, inputs, now, time.Second)
	if prefix != 2 {
		t.Fatalf("payload budget split at %d rows instead of the first whole page", prefix)
	}
	for i := range inputs {
		plan, accepted := writer.PrepareGuardedVelocityInput(rows[2*i], inputs[i], now, time.Second)
		if !accepted || plan == nil {
			t.Fatalf("large input %d did not produce a reusable plan", i)
		}
		inputs[i].Plan = plan
	}
	if preparedPrefix := writer.FittingV2PageGuardedBatch(rows, inputs, now, time.Second); preparedPrefix != prefix {
		t.Fatalf("prepared budget split at %d rows, want %d", preparedPrefix, prefix)
	}
	attempts := backend.attempts
	if updated, applied, err := writer.TryCommitPageGuardedInputs(ctx, rows, inputs, now, time.Second, nil); updated != nil ||
		applied || err != nil || backend.attempts != attempts {
		t.Fatalf("an over-budget batch reached the backend: applied=%t calls=%d err=%v", applied, backend.attempts-attempts, err)
	}
	for i, batch := range [][]Record{rows[:prefix], rows[prefix:]} {
		updated, applied, err := writer.TryCommitPageGuardedInputs(ctx, batch, inputs[i:i+1], now, time.Second, nil)
		if err != nil || !applied || len(updated) != len(batch) {
			t.Fatalf("page %d with input did not commit: rows=%d applied=%t err=%v", i, len(updated), applied, err)
		}
		bytes := 0
		for _, check := range backend.checks {
			bytes += len(check.Key)
		}
		for _, write := range backend.writes {
			bytes += len(write.Key) + len(write.Data)
		}
		if bytes <= maxMotionBytes/2 || bytes > maxMotionBytes {
			t.Fatalf("unexpected physical weight for the large command: %d", bytes)
		}
	}
	if backend.attempts-attempts != 2 {
		t.Fatalf("expected exactly two submitted batches, got %d", backend.attempts-attempts)
	}
}
