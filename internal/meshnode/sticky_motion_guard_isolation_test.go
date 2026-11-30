package meshnode

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestGuardedVelocityPrecheckReleasesOnlyIncompatibleInput(t *testing.T) {
	t.Run("recomputed", func(t *testing.T) { testGuardedVelocityPrecheckReleasesOnlyIncompatibleInput(t, false) })
	t.Run("prepared", func(t *testing.T) { testGuardedVelocityPrecheckReleasesOnlyIncompatibleInput(t, true) })
}

func testGuardedVelocityPrecheckReleasesOnlyIncompatibleInput(t *testing.T, planReuse bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backend := &multiBatchVelocityKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
	node := newTickFixtureWithPageWire(t, backend, true, true, true, true)
	node.config.StickyMotionMarkerDelta = true
	node.config.StickyMotionLargePageGuardBatch = true
	node.config.StickyMotionGuardedVelocityPrecheck = true
	node.config.StickyMotionGuardedVelocityPlanReuse = planReuse
	node.tickVelocity = newTickVelocityQueue(tickVelocityLimit)
	var ids []foundation.EntityID
	for _, x := range []float64{node.config.Bounds.Min.X + 1, 1, 2} {
		row, err := node.store.Create(ctx, node.identity(), entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: x}, Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, row.Authority.Entity)
	}
	bad := queuedTickVelocityInput(ids[0], "turn-outside-world")
	bad.Command.Vector.X = -2000
	key, err := operationKey("command:", "turn-outside-world", bad.Command)
	if err != nil {
		t.Fatal(err)
	}
	bad.Key = *key
	first := queueTickVelocity(t, node.tickVelocity, ctx, bad)
	nextFirst := queueTickVelocity(t, node.tickVelocity, ctx, queuedTickVelocityInput(ids[0], "later-same-entity"))
	valid := queueTickVelocity(t, node.tickVelocity, ctx, queuedTickVelocityInput(ids[1], "valid"))
	canceledCtx, cancelRequest := context.WithCancel(ctx)
	defer cancelRequest()
	canceled := queueTickVelocity(t, node.tickVelocity, canceledCtx, queuedTickVelocityInput(ids[2], "cancel"))
	cancelRequest()
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if reply := node.tickVelocity.wait(first, time.Time{}); !reply.fallback || reply.err != nil {
		t.Fatalf("incompatible request did not resume scalar: %+v", reply)
	}
	if reply := node.tickVelocity.wait(valid, time.Time{}); reply.fallback || reply.err != nil {
		t.Fatalf("valid sibling was not committed in the batch: %+v", reply)
	}
	if reply := node.tickVelocity.wait(canceled, time.Time{}); !errors.Is(reply.err, context.Canceled) ||
		errors.Is(reply.err, authoritykv.ErrResultUnknown) || reply.fallback {
		t.Fatalf("canceled request was admitted to the batch: %+v", reply)
	}
	if node.tickVelocity.active[ids[0]] != first || len(node.tickVelocity.pending) != 1 || node.tickVelocity.pending[0] != nextFirst {
		t.Fatal("a following request overtook the released first request")
	}
	if node.load.motionBatches.guardInputsReleased.Load() != 1 || node.load.motionBatches.guardApplied.Load() != 1 ||
		node.load.motionBatches.guardFallback.Load() != 0 {
		t.Fatal("ineligible request still caused a batch-level fallback")
	}
	wantPlanned := uint64(0)
	if planReuse {
		wantPlanned = 1
	}
	if planned := node.load.motionBatches.guardInputsPlanned.Load(); planned != wantPlanned || valid.plan != nil {
		t.Fatalf("reuse=%v prepared %d plans, want %d with the submitted plan consumed", planReuse, planned, wantPlanned)
	}
	oldStep := readTickMover(t, node, ids[0])
	goodStep := readTickMover(t, node, ids[1])
	if oldStep.State.Position.X != node.config.Bounds.Min.X+1.001 || oldStep.State.Version != 2 || oldStep.State.Velocity.X != 1 ||
		goodStep.State.Position.X != 1.002 || goodStep.State.Version != 3 || goodStep.State.Velocity.X != 2 {
		t.Fatalf("command or original step was reordered: %+v %+v", oldStep.State, goodStep.State)
	}
	var receipt authority.JournalEntry
	_, err = node.store.ReplayJournal(ctx, goodStep.Revision-1, func(entry authority.JournalEntry) error {
		receipt = entry
		return nil
	})
	if err != nil || receipt.ID != valid.input.Key.ID || receipt.Version != goodStep.State.Version-1 || receipt.Revision != goodStep.Revision {
		t.Fatalf("valid receipt should describe the state before the acknowledged step: %+v %v", receipt, err)
	}
	if hit, err := node.store.LookupReceipt(ctx, ids[2], canceled.input.Key); err != nil || hit {
		t.Fatalf("canceled request left a receipt: %t %v", hit, err)
	}
	if _, err := node.commandVelocityLocal(ctx, bad.Command, bad.Key, nil, &bad.Condition); err != nil {
		t.Fatalf("scalar input after original motion: %v", err)
	}
	node.tickVelocity.finishFallback(first)
	if record := readTickMover(t, node, ids[0]); record.State.Position != oldStep.State.Position ||
		record.State.Velocity.X != -2000 || record.State.Version != oldStep.State.Version+1 {
		t.Fatalf("scalar input lost the completed original step: %+v", record.State)
	}
}

func TestGuardedV2StopKeepsWideTailCohortWhole(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	backend := &multiBatchVelocityKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
	node := newTickFixtureWithPageWidth(t, backend, true, true, true, true, true)
	node.config.StickyMotionMarkerDelta = true
	node.config.StickyMotionLargePageGuardBatch = true
	node.config.StickyMotionGuardedStopBatch = true
	const stopID = authority.WideMotionPageWidth + 1
	stopPosition := node.config.Bounds.Min.X + .0005
	for id := 1; id <= authority.MaxLargePageGuardMotionBatch+1; id++ {
		spec := entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 1}}
		if id == stopID {
			spec.Position.X, spec.Velocity.X = stopPosition, -1
		}
		if _, err := node.store.Create(ctx, node.identity(), spec); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if node.load.motionBatches.guardApplied.Load() != 2 || node.load.motionBatches.guardStopsCommitted.Load() != 1 ||
		node.load.motionBatches.guardFallback.Load() != 0 {
		t.Fatal("stop invalidated a continuation in the same physical page")
	}
	stopped, tail := readTickMover(t, node, stopID), readTickMover(t, node, authority.MaxLargePageGuardMotionBatch+1)
	if stopped.State.Position.X != stopPosition || stopped.State.Velocity != (foundation.Vec2{}) ||
		tail.State.Position.X != .001 || tail.Revision != stopped.Revision {
		t.Fatalf("tail mover and stop did not share a durable commit: %+v %+v", stopped.State, tail.State)
	}
}
