//go:build go1.25

package meshnode

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestStickyMotionPrelockUsesLockedTimerCutoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		n, kv := newStickyPrelockFixture(t, prelockMemory{authoritykv.NewMemory()})
		mover := tickMover(t, n)
		other := tickMover(t, n)
		timer := authority.Timer{
			ID: "stop-before-motion", At: time.Now().UTC().Add(time.Second),
			Command: entity.Command{Target: mover.Authority.Entity, Kind: entity.SetVelocity},
		}
		scheduled, err := n.store.Commit(ctx, n.identity(), mover, authority.Update{
			State: mover.State, Timers: []authority.Timer{timer},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, tick := gateStickyPrelockTick(t, ctx, n, kv)
		time.Sleep(time.Second)
		close(kv.release)
		if err := stickyPrelockTickResult(t, ctx, tick); err != nil {
			t.Fatal(err)
		}
		current := readTickMover(t, n, mover.Authority.Entity)
		if current.State.Position != scheduled.State.Position || current.State.Velocity != (foundation.Vec2{}) ||
			current.State.Version != scheduled.State.Version+1 || len(current.Timers) != 0 {
			t.Fatalf("timer due after capture did not stop motion first: %+v", current)
		}
		next := readTickMover(t, n, other.Authority.Entity)
		if next.State.Position.X != .001 || next.State.Version != other.State.Version+1 {
			t.Fatalf("other entity did not move while the timer fired: %+v", next)
		}
		requirePrelockCounts(t, n, 1, 1, 0, 1)
		if err := n.tick(ctx); err != nil {
			t.Fatal(err)
		}
		if next := readTickMover(t, n, mover.Authority.Entity); next.Revision != current.Revision {
			t.Fatal("the next tick repeated the timer")
		}
	})
}
