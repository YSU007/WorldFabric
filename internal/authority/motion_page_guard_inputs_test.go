package authority

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

func TestPageGuardMotionCommitsVelocityReceiptsWithStep(t *testing.T) {
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixture(t)
	condition := entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true}
	now := time.Now()
	var inputs []MotionVelocityInput
	for range 2 {
		row, err := store.Create(ctx, actor, entity.Spec{Kind: "player",
			Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{"health": {Data: []byte("1"), Public: true}}})
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, MotionVelocityInput{Condition: condition, Key: commandKey("input", "reversed"),
			Command: entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1}}})
	}
	other := createMover(t, store, actor, 3)
	writer, rows := guardedMotionSample(t, store, index, actor, 3)
	attempts := backend.attempts
	proofs := map[foundation.EntityID]MotionVelocityProof{}
	results, committed, err := writer.TryCommitPageGuardedInputs(ctx, rows, inputs, now, time.Second,
		func(id foundation.EntityID, proof MotionVelocityProof) { proofs[id] = proof })
	if err != nil || !committed || len(results) != 3 || backend.attempts != attempts+1 {
		t.Fatalf("expected one durable input and motion batch: committed=%t rows=%d err=%v", committed, len(results), err)
	}
	if len(proofs) != 1 || proofs[other.Authority.Entity].compact == nil {
		t.Fatal("only independently overlaid rows may produce exact velocity proofs")
	}
	revision := results[0].Revision
	for i, input := range inputs {
		result := results[i]
		id := input.Command.Target
		key := store.receiptKey(id, input.Key.ID)
		value, exists, err := backend.Get(ctx, key)
		if err != nil || !exists || value.Revision != revision {
			t.Fatalf("command receipt did not share motion revision: %d %t %v", value.Revision, exists, err)
		}
		receipt, err := readReceipt(value, id, input.Key.ID)
		if err != nil || receipt.Outcome != Applied || receipt.Digest != input.Key.Digest ||
			receipt.Version != rows[i].State.Version+1 || receipt.ViewVersion != rows[i].State.ViewVersion+1 ||
			result.State.Position.X != 1 || result.State.Velocity.X != -1 || result.State.Version != receipt.Version+1 {
			t.Fatalf("receipt must describe the input version before the step: %+v %+v %v", receipt, result.State, err)
		}
		check := store.motionPages.baseGuardKey(actor.Node, id)
		guard, exists, err := backend.Get(ctx, check)
		if !exists || err != nil || guard.Revision != revision {
			t.Fatalf("materialized input did not fence its owner cohort: %+v %t %v", guard, exists, err)
		}
	}
	writer, rows = guardedMotionSample(t, store, index, actor, 3)
	if result, applied, err := writer.TryCommitPageGuardedInputs(ctx, rows, inputs, now, time.Second, nil); result != nil || applied || err != nil {
		t.Fatalf("already acknowledged commands must return to scalar receipt replay: %t %v", applied, err)
	}
	for _, input := range inputs {
		found, err := store.LookupReceipt(ctx, input.Command.Target, input.Key)
		if !found || err != nil {
			t.Fatal("rejected replay changed the original stored receipt")
		}
	}
}
