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

func TestSpeculativeInventoryTimerBecomesDueAfterCapture(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		n, kv := newSpeculativeInventoryFixture(t, authoritykv.NewMemory())
		mover := tickMover(t, n)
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
		kv.gateRead.Store(true)
		tick := make(chan error, 1)
		go func() { tick <- n.tick(ctx) }()
		<-kv.captured
		if !time.Now().Before(timer.At) {
			t.Fatal("test timer was already due when inventory was captured")
		}
		time.Sleep(time.Second)
		close(kv.release)
		if err := <-tick; err != nil {
			t.Fatal(err)
		}
		current := readTickMover(t, n, mover.Authority.Entity)
		if current.State.Position != scheduled.State.Position || current.State.Velocity != (foundation.Vec2{}) ||
			current.State.Version != scheduled.State.Version+1 || len(current.Timers) != 0 {
			t.Fatalf("newly due timer did not stop motion first: %+v", current)
		}
		requireInventoryCounts(t, n, 1, 1, 0, 1)
		if err := n.tick(ctx); err != nil {
			t.Fatal(err)
		}
		if next := readTickMover(t, n, mover.Authority.Entity); next.Revision != current.Revision {
			t.Fatal("next tick repeated the timer")
		}
	})
}
