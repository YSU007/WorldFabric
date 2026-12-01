package authority

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestPageGuardMotionCommitsVelocityReceiptsWithStep(t *testing.T) {
	t.Run("recomputed", func(t *testing.T) { testPageGuardMotionCommitsVelocityReceiptsWithStep(t, false) })
	t.Run("prepared", func(t *testing.T) { testPageGuardMotionCommitsVelocityReceiptsWithStep(t, true) })
}

func testPageGuardMotionCommitsVelocityReceiptsWithStep(t *testing.T, planReuse bool) {
	t.Helper()
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixtureWithWire(t, planReuse)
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
	if planReuse {
		for i := range inputs {
			plan, accepted := writer.PrepareGuardedVelocityInput(rows[i], inputs[i], now, time.Second)
			if !accepted || plan == nil {
				t.Fatalf("input %d was not prepared", i)
			}
			inputs[i].Plan = plan
		}
	}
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
			receipt.Version != rows[i].State.Version+1 || receipt.ViewVersion != rows[i].State.ViewVersion ||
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

func TestGuardedVelocityPlanBindsExactInputAndSample(t *testing.T) {
	ctx := context.Background()
	store, index, actor, _ := guardedMotionFixtureWithWire(t, true)
	row, err := store.Create(ctx, actor, entity.Spec{
		Kind: "player", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"health": {Data: []byte("1"), Public: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 1)
	otherWriter, _ := guardedMotionSample(t, store, index, actor, 1)
	now := time.Now()
	input := MotionVelocityInput{
		Key: commandKey("input", "original"),
		Command: entity.Command{
			Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1},
			Component: entity.Component{Data: []byte("payload")},
		},
		Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
	}
	plan, ok := writer.PrepareGuardedVelocityInput(rows[0], input, now, time.Second)
	if !ok || plan == nil {
		t.Fatal("expected an encoded plan")
	}
	input.Plan = plan
	base := rows[0].tickBase
	_, receipt, body, ok := writer.guardedVelocityWrites(base, input, now, time.Second)
	if !ok || &body[0] != &plan.body[0] || &receipt.Data[0] != &plan.receipt.Data[0] {
		t.Fatal("exact repeats did not reuse the prepared bytes")
	}

	otherBase := *base
	for _, test := range []struct {
		name   string
		change func(*MotionVelocityInput)
		writer *MotionWriter
		base   *tickBase
		now    time.Time
		step   time.Duration
	}{
		{name: "different writer", writer: otherWriter},
		{name: "different sample", base: &otherBase},
		{name: "different cutoff", now: now.Add(time.Nanosecond)},
		{name: "different step", step: 2 * time.Second},
		{name: "different key", change: func(in *MotionVelocityInput) { in.Key = commandKey("another", "original") }},
		{name: "different command", change: func(in *MotionVelocityInput) { in.Command.Vector.X = -0.5 }},
		{name: "signed zero", change: func(in *MotionVelocityInput) { in.Command.Vector.Y = math.Copysign(0, -1) }},
		{name: "invalid condition", change: func(in *MotionVelocityInput) { in.Condition.Key = "missing" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := input
			changed.Command.Component.Data = bytes.Clone(input.Command.Component.Data)
			if test.change != nil {
				test.change(&changed)
			}
			w, sample, cutoff, step := writer, base, now, time.Second
			if test.writer != nil {
				w = test.writer
			}
			if test.base != nil {
				sample = test.base
			}
			if !test.now.IsZero() {
				cutoff = test.now
			}
			if test.step != 0 {
				step = test.step
			}
			_, receipt, body, ok := w.guardedVelocityWrites(sample, changed, cutoff, step)
			changed.Plan = nil
			_, plainReceipt, plainBody, plainOK := w.guardedVelocityWrites(sample, changed, cutoff, step)
			if ok != plainOK || receipt.Key != plainReceipt.Key ||
				!bytes.Equal(receipt.Data, plainReceipt.Data) || !bytes.Equal(body, plainBody) ||
				(ok && &body[0] == &plan.body[0]) {
				t.Fatal("a changed input or sample used the previous plan")
			}
		})
	}
	input.Command.Component.Data[0] = 'P'
	_, receipt, body, ok = writer.guardedVelocityWrites(base, input, now, time.Second)
	if !ok || &body[0] == &plan.body[0] || bytes.Equal(receipt.Data, plan.receipt.Data) {
		t.Fatal("mutating the caller's command changed the plan's input identity")
	}
}

func TestGuardedVelocityPlanPreservesCASAndLostAcknowledgement(t *testing.T) {
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixtureWithWire(t, true)
	first, err := store.Create(ctx, actor, entity.Spec{Kind: "player",
		Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"health": {Data: []byte("1"), Public: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	id := first.Authority.Entity
	input := MotionVelocityInput{
		Key: commandKey("input", "original"), Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
		Command: entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1}},
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 1)
	initialPlan, ok := writer.PrepareGuardedVelocityInput(rows[0], input, now, time.Second)
	if !ok || initialPlan == nil {
		t.Fatal("missing initial plan")
	}
	input.Plan = initialPlan
	guard := store.motionPages.baseGuardKey(actor.Node, id)
	ok, err = backend.compactVelocityBackend.Transact(ctx, nil, []authoritykv.Write{{Key: guard, Data: []byte{1}}})
	if !ok || err != nil {
		t.Fatalf("advance page guard: %t %v", ok, err)
	}
	results, applied, err := writer.TryCommitPageGuardedInputs(ctx, rows, []MotionVelocityInput{input}, now, time.Second, nil)
	if err != nil || applied || len(results) != 0 {
		t.Fatalf("concurrent guard change committed a prepared plan: %t %v", applied, err)
	}
	if hit, err := store.LookupReceipt(ctx, id, input.Key); hit || err != nil {
		t.Fatalf("rejected prepared plan left a receipt: %t %v", hit, err)
	}
	writer, rows = guardedMotionSample(t, store, index, actor, 1)
	input.Plan, ok = writer.PrepareGuardedVelocityInput(rows[0], input, now, time.Second)
	if !ok || input.Plan == nil || input.Plan == initialPlan {
		t.Fatal("the fresh sample must prepare its own plan")
	}
	backend.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision <= 0 || err != nil {
			t.Fatalf("fixture expected a durable commit: %t %d %v", applied, revision, err)
		}
		return applied, revision, context.DeadlineExceeded
	}
	results, applied, err = writer.TryCommitPageGuardedInputs(ctx, rows, []MotionVelocityInput{input}, now, time.Second, nil)
	if !errors.Is(err, authoritykv.ErrResultUnknown) || applied || len(results) != 0 {
		t.Fatalf("lost acknowledgement permitted fallback: %t %v", applied, err)
	}
	if hit, err := store.LookupReceipt(ctx, id, input.Key); !hit || err != nil {
		t.Fatalf("durable receipt missing after lost acknowledgement: %t %v", hit, err)
	}
	current := storedRecord(t, store, id)
	if current.State.Position.X != 1 || current.State.Velocity.X != -1 || current.State.Version != first.State.Version+2 {
		t.Fatalf("unknown prepared commit wrote an unexpected state: %+v", current.State)
	}
}
