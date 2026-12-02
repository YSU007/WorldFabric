package meshnode

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
)

func TestColdCandidateTickKeepsTimersAndQueuedStarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n := stampedColdNode(t)
	n.config.DurableStickyOwnership = true
	n.config.SimulationMode = simulation.Hybrid
	n.config.TickInterval = 50 * time.Millisecond
	n.config.StickyMotionPageGuards = true
	n.config.StickyMotionTickVelocity = true
	n.config.StickyMotionColdVelocityBatch = true
	n.tickVelocity = newTickVelocityQueue(tickVelocityLimit)
	defer n.tickVelocity.close()

	start := coldTickRecord(t, n, 0)
	timed := coldTickRecord(t, n, 0)
	for range 129 {
		coldTickRecord(t, n, 0)
	}
	due := authority.Timer{ID: "due", At: time.Unix(1, 0), Command: entity.Command{
		Target: timed.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 1},
	}}
	pending, err := n.store.Commit(ctx, n.identity(), timed, authority.Update{State: timed.State, Timers: []authority.Timer{due}})
	if err != nil {
		t.Fatal(err)
	}

	var sample tickInventory
	for range 3 {
		sample, err = n.readTickInventory(ctx, tickCombined, true, &n.tickScratch)
		if err != nil {
			t.Fatal(err)
		}
	}
	i, j := sample.work.NextPreMotionSpan(0)
	tailStart, tailEnd := sample.work.NextPreMotionSpan(j)
	if j-i != 1 || sample.records[i].Authority.Entity != timed.Authority.Entity || tailStart != tailEnd ||
		n.hasLocalMotion(sample.work, time.Now()) {
		t.Fatal("fixture did not prove its stationary rows while retaining timer work")
	}
	input := queuedTickVelocityInput(start.Authority.Entity, "cold")
	request := queueTickVelocity(t, n.tickVelocity, ctx, input)
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	reply := n.tickVelocity.wait(request, time.Time{})
	active := readTickMover(t, n, start.Authority.Entity)
	if reply.err != nil || reply.fallback || reply.owner != active.Authority || active.Revision <= start.Revision ||
		active.State.Velocity != input.Command.Vector || active.State.Position != start.State.Position ||
		n.known[start.Authority.Entity].revision != active.Revision {
		t.Fatalf("queued cold start did not commit and publish before the reply: %+v, %+v", reply, active)
	}
	if _, found, err := n.store.ResolveCommand(ctx, start.Authority.Entity, input.Key); err != nil || !found {
		t.Fatalf("queued cold start receipt missing: found=%t, err=%v", found, err)
	}
	settled := readTickMover(t, n, timed.Authority.Entity)
	if settled.Revision <= pending.Revision || len(settled.Timers) != 0 || settled.State.Position != due.Command.Vector {
		t.Fatalf("due timer was skipped: %+v", settled)
	}

	// The cached topology still names the same worker and cell. A replaced
	// incarnation must nevertheless fail admission before any further step.
	if err := n.store.Detach(ctx, n.identity()); err != nil {
		t.Fatal(err)
	}
	replacement := n.member
	replacement.Incarnation = "next"
	if err := n.store.Attach(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("old incarnation Tick after member replacement: %v", err)
	}
	if current := readTickMover(t, n, start.Authority.Entity); current.Revision != active.Revision {
		t.Fatal("a stale Worker advanced authoritative motion")
	}
}
