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
	"distributed_world_engine/internal/authoritykv"
)

func TestCoalescedHybridMotionUsesTimerVelocity(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.SimulationMode, n.config.TickInterval = simulation.Hybrid, time.Second
	start := tickMover(t, n)
	timer := authority.Timer{ID: "timed-velocity", At: time.Now().UTC().Add(-time.Second), Command: entity.Command{
		Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 3},
	}}
	pending, err := n.store.Commit(ctx, n.identity(), start, authority.Update{State: start.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.runTick(ctx, tickCombined); err != nil {
		t.Fatal(err)
	}
	moved := readTickMover(t, n, start.Authority.Entity)
	if moved.State.Position.X != 3 || moved.State.Velocity != timer.Command.Vector ||
		moved.State.Version != pending.State.Version+2 || len(moved.Timers) != 0 {
		t.Fatalf("combined pass did not apply the timer then one fixed step: %+v", moved)
	}
	assertCombinedTimerReceipt(t, n, timer)
}

func TestCoalescedHybridTimerHandoffStopsSourceMotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	west, east := f.nodes[0], f.nodes[1]
	for _, n := range f.nodes {
		n.config.SimulationMode, n.config.TickInterval = simulation.Hybrid, 250*time.Millisecond
	}
	start := f.before[0]
	timer := authority.Timer{ID: "timed-cell-change", At: time.Now().UTC().Add(-time.Second), Command: entity.Command{
		Target: start.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: .25},
	}}
	pending, err := west.store.Commit(ctx, west.identity(), start, authority.Update{State: start.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	if err := west.runTick(ctx, tickCombined); err != nil {
		t.Fatal(err)
	}
	moved := readTickMover(t, east, start.Authority.Entity)
	if !east.owns(moved) || moved.Authority.Epoch != pending.Authority.Epoch+1 || moved.Fencing == pending.Fencing ||
		len(moved.Timers) != 0 || moved.State.Position != timer.Command.Vector ||
		moved.State.Velocity != pending.State.Velocity || moved.State.Version != pending.State.Version+1 {
		t.Fatalf("source integrated after its due timer transferred authority: %+v", moved)
	}
	assertCombinedTimerReceipt(t, east, timer)
	if err := east.runTick(ctx, tickMotion); err != nil {
		t.Fatal(err)
	}
	active := readTickMover(t, east, start.Authority.Entity)
	if active.Authority != moved.Authority || active.Fencing != moved.Fencing ||
		active.State.Position.X != .75 || active.State.Version != moved.State.Version+1 {
		t.Fatalf("target did not own the next velocity step: %+v", active)
	}
}

func assertCombinedTimerReceipt(t *testing.T, n *Node, timer authority.Timer) {
	t.Helper()
	key, err := operationKey("fire:", timer.ID, timer.Command)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := n.store.LookupReceipt(context.Background(), timer.Command.Target, *key)
	if err != nil || !ok {
		t.Fatalf("no durable timer receipt: %t, %v", ok, err)
	}
}

func TestCoalescedHybridCountersPublishTogether(t *testing.T) {
	var counts loadCounters
	failed := errors.New("shared pass failed")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 1024 {
			var err error
			if i%2 == 0 {
				err = failed
			}
			counts.finishCadence(true, true, time.Millisecond, time.Now(), err)
		}
	}()
	for {
		motion, events, coalesced := counts.cadenceSnapshot()
		if motion != events || motion.attempts != coalesced || motion.failures != (motion.attempts+1)/2 {
			t.Fatalf("incoherent shared attempt counters: motion=%+v events=%+v combined=%d", motion, events, coalesced)
		}
		select {
		case <-done:
			counts.finishCadence(true, false, time.Millisecond, time.Now(), nil)
			motion, events, coalesced = counts.cadenceSnapshot()
			if motion != (cadenceCounts{attempts: 1025, failures: 512}) ||
				events != (cadenceCounts{attempts: 1024, failures: 512}) || coalesced != 1024 {
				t.Fatalf("unshared motion changed event accounting: motion=%+v events=%+v combined=%d", motion, events, coalesced)
			}
			return
		default:
		}
	}
}
