package meshnode

import (
	"context"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestSampledPageGuardBudgetWithTickVelocityAndStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	backend := &multiBatchVelocityKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
	n := newTickFixtureWithPageWidth(t, backend, true, true, true, true, true)
	n.config.StickyMotionMarkerDelta = true
	n.config.StickyMotionLargePageGuardBatch = true
	n.config.StickyMotionSampledPageGuardBudget = true
	n.config.StickyMotionGuardedStopBatch = true
	n.config.StickyMotionTickVelocity = true
	n.tickVelocity = newTickVelocityQueue(tickVelocityLimit)
	const pages, count = 20, 1250
	const stopID foundation.EntityID = 1
	boundary := n.config.Bounds.Min.X + .0005
	var mover, last foundation.EntityID
	for page := range pages {
		if _, err := n.store.RaiseEntityIDFloor(ctx, foundation.EntityID(page*authority.WideMotionPageWidth)); err != nil {
			t.Fatal(err)
		}
		rows := count / pages
		if page < count%pages {
			rows++
		}
		for row := range rows {
			spec := entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 1},
				Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}}}
			if page == 0 && row == 0 {
				spec.Position.X, spec.Velocity.X = boundary, -1
			}
			record, err := n.store.Create(ctx, n.identity(), spec)
			if err != nil {
				t.Fatal(err)
			}
			if page == 0 && row == 1 {
				mover = record.Authority.Entity
			}
			last = record.Authority.Entity
		}
	}
	commits := 0
	backend.afterCommit = func() error {
		commits++
		return nil
	}
	for tick := 1; tick <= 2; tick++ {
		input := queuedTickVelocityInput(mover, "sampled-budget-velocity-"+strconv.Itoa(tick))
		if tick == 2 {
			input = queuedTickVelocityInput(last, "sampled-budget-last")
		}
		request := queueTickVelocity(t, n.tickVelocity, ctx, input)
		if err := n.tick(ctx); err != nil {
			t.Fatal(err)
		}
		if reply := n.tickVelocity.wait(request, time.Time{}); reply.err != nil || reply.fallback {
			t.Fatalf("tick %d: input was not acknowledged by the motion commit: %+v", tick, reply)
		}
		if commits != tick || n.load.motionBatches.guardApplied.Load() != uint64(tick) ||
			n.load.motionBatches.guardFallback.Load() != 0 || n.load.motionBatches.guardStopsCommitted.Load() != 1 {
			t.Fatalf("tick %d: commits=%d guarded=%d fallbacks=%d stops=%d", tick, commits,
				n.load.motionBatches.guardApplied.Load(), n.load.motionBatches.guardFallback.Load(), n.load.motionBatches.guardStopsCommitted.Load())
		}
	}
	stopped, first, tail := readTickMover(t, n, stopID), readTickMover(t, n, mover), readTickMover(t, n, last)
	if stopped.State.Position.X != boundary || stopped.State.Velocity != (foundation.Vec2{}) ||
		first.State.Position.X != .004 || tail.State.Position.X != .003 || first.Revision != tail.Revision {
		t.Fatalf("stop, input or sample tail was not integrated once: %+v %+v %+v", stopped.State, first.State, tail.State)
	}
}
