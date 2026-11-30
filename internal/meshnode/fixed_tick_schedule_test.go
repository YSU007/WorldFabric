package meshnode

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestFixedTickScheduleBoundsBacklogAndKeepsPhase(t *testing.T) {
	start := time.Unix(0, 0)
	step := 50 * time.Millisecond
	schedule := newFixedTickSchedule(start, step)
	for i, test := range []struct {
		at, want int
		retained bool
		skipped  uint64
	}{
		{at: 49}, {at: 50, want: 50}, {at: 65},
		{at: 320, want: 200, retained: true, skipped: 2},
		{at: 321, want: 250, retained: true},
		{at: 330, want: 300}, {at: 349},
		{at: 350, want: 350},
		{at: 30499, want: 30350, retained: true, skipped: 599},
		{at: 30500, want: 30400, retained: true},
		{at: 30500, want: 30450, retained: true},
		{at: 30500, want: 30500}, {at: 30549}, {at: 30550, want: 30550},
	} {
		due, retained, skipped := schedule.take(start.Add(time.Duration(test.at) * time.Millisecond))
		var want time.Time
		if test.want != 0 {
			want = start.Add(time.Duration(test.want) * time.Millisecond)
		}
		if !due.Equal(want) || retained != test.retained || skipped != test.skipped {
			t.Fatalf("step %d got deadline=%v retained=%t skipped=%d, want %v %t %d",
				i, due, retained, skipped, want, test.retained, test.skipped)
		}
	}
}

func TestFixedTickCatchupExecutesFullDurablePassesWithOrderedReceipts(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.SimulationMode, n.config.TickInterval = simulation.Hybrid, 50*time.Millisecond
	n.config.WorkerTickCatchup = true
	before := tickMover(t, n)
	id := before.Authority.Entity
	due := time.Now().Add(-time.Second)
	timers := []authority.Timer{
		{ID: "first", At: due, Command: entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 20}}},
		{ID: "second", At: due.Add(time.Millisecond),
			Command: entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 40}}},
	}
	pending, err := n.store.Commit(ctx, n.identity(), before, authority.Update{State: before.State, Timers: timers})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(0, 0)
	schedule := newFixedTickSchedule(start, n.config.TickInterval)
	now := start.Add(300 * time.Millisecond)
	var realPasses, dropped uint64
	for {
		pulse, _, skipped := schedule.take(now)
		if pulse.IsZero() {
			break
		}
		dropped += skipped
		if err := n.runTick(ctx, tickCombined); err != nil {
			t.Fatal(err)
		}
		realPasses++
	}
	after := readTickMover(t, n, id)
	if realPasses != 3 || dropped != 3 || after.State.Position.X != 6 || after.State.Version != pending.State.Version+5 ||
		len(after.Timers) != 0 || after.Authority != pending.Authority || after.Fencing != pending.Fencing {
		t.Fatalf("unexpected Tick or durable state: real=%d skipped=%d got=%+v", realPasses, dropped, after)
	}
	var effects []float64
	if _, err := n.store.ReplayJournal(ctx, pending.Revision, func(entry authority.JournalEntry) error {
		if entry.Entity == id && entry.Effect != nil && entry.Effect.Kind == entity.SetVelocity {
			effects = append(effects, entry.Effect.Vector.X)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(effects, []float64{20, 40}) {
		t.Fatalf("missed, reordered, or duplicated timer effects: %v", effects)
	}
}

func TestFixedTickCatchupDoesNotDispatchAfterCancellation(t *testing.T) {
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.WorkerTickCatchup = true
	n.config.TickInterval = time.Nanosecond
	before := tickMover(t, n)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := n.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled worker: %v", err)
	}
	motion, _, _ := n.load.cadenceSnapshot()
	after := readTickMover(t, n, before.Authority.Entity)
	if motion.attempts != 0 || n.load.tickCatchupRetained.Load() != 0 || n.load.tickCatchupSkipped.Load() != 0 ||
		after.Revision != before.Revision {
		t.Fatalf("a due wake-up won over cancellation: motion=%+v, record=%+v", motion, after)
	}
}
