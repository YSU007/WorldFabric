package meshnode

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestStickyMotionLargePageGuardBatch(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		large, inputs, loseACK, cancelTick bool
		commits                            int
	}{
		{name: "default candidate bound", commits: 4},
		{name: "one position commit", large: true, commits: 1},
		{name: "two commits with receipts", large: true, inputs: true, commits: 2},
		{name: "second acknowledgement lost", large: true, inputs: true, loseACK: true, commits: 2},
		{name: "cancel after first commit", large: true, inputs: true, cancelTick: true, commits: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			tickCtx, cancelTick := context.WithCancel(ctx)
			defer cancelTick()
			backend := &multiBatchVelocityKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
			n := newTickFixtureWithPageWire(t, backend, true, true, true, true)
			n.config.StickyMotionMarkerDelta = true
			n.config.StickyMotionLargePageGuardBatch = tc.large
			if tc.inputs {
				n.config.StickyMotionTickVelocity = true
				n.config.StickyMotionGuardReuseRebase = true
				n.tickVelocity = newTickVelocityQueue(tickVelocityLimit)
			}
			spec := entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 1},
				Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}}}
			const pages, rowsPerPage, pageWidth = 40, 16, 128
			var requests []*tickVelocityRequest
			for page := range pages {
				if _, err := n.store.RaiseEntityIDFloor(ctx, foundation.EntityID(page*pageWidth)); err != nil {
					t.Fatal(err)
				}
				for row := range rowsPerPage {
					record, err := n.store.Create(ctx, n.identity(), spec)
					if err != nil {
						t.Fatal(err)
					}
					if tc.inputs && row == 0 && (page < tickVelocityLimit-1 || page == pages-1) {
						input := queuedTickVelocityInput(record.Authority.Entity, "large-motion")
						requests = append(requests, queueTickVelocity(t, n.tickVelocity, ctx, input))
					}
				}
			}
			commits := 0
			backend.afterCommit = func() error {
				commits++
				for _, request := range requests {
					if len(request.done) != 0 {
						t.Fatal("velocity response arrived before projection")
					}
				}
				if tc.loseACK && commits == tc.commits {
					return authoritykv.ErrResultUnknown
				}
				if tc.cancelTick && commits == 1 {
					cancelTick()
				}
				return nil
			}
			err := n.tick(tickCtx)
			var expectedError error
			switch {
			case tc.loseACK:
				expectedError = authoritykv.ErrResultUnknown
			case tc.cancelTick:
				expectedError = context.Canceled
			}
			if !errors.Is(err, expectedError) || commits != tc.commits || n.load.motionBatches.guardFallback.Load() != 0 {
				t.Fatalf("Tick result=%v commits=%d guarded fallbacks=%d", err, commits, n.load.motionBatches.guardFallback.Load())
			}
			lastMover := foundation.EntityID((pages-1)*pageWidth + rowsPerPage)
			last := readTickMover(t, n, lastMover)
			wantVersion, wantPosition := foundation.Version(2), .001
			if tc.cancelTick {
				wantVersion, wantPosition = 1, 0
			}
			if last.State.Version != wantVersion || last.State.Position.X != wantPosition {
				t.Fatalf("last page did not move exactly once: %+v", last.State)
			}
			for _, request := range requests {
				id := request.input.Command.Target
				lastPage := id == foundation.EntityID((pages-1)*pageWidth+1)
				reply := n.tickVelocity.wait(request, time.Time{})
				receipt, found, err := n.store.ResolveCommand(ctx, id, request.input.Key)
				if tc.cancelTick && lastPage {
					if !reply.fallback || reply.err != nil || err != nil || found {
						t.Fatalf("canceled before submission, got reply=%+v receipt=%t err=%v", reply, found, err)
					}
					n.tickVelocity.finishFallback(request)
					continue
				}
				mover := readTickMover(t, n, id)
				neighbor := readTickMover(t, n, id+1)
				if err != nil || !found || receipt.Revision != mover.Revision || neighbor.Revision != mover.Revision ||
					mover.State.Version != 3 || mover.State.Position.X != .002 || mover.State.Velocity.X != 2 {
					t.Fatalf("entity %d lost a page update, guard, or durable receipt: %+v %t %v", id, mover, found, err)
				}
				if tc.cancelTick || lastPage && tc.loseACK {
					if !errors.Is(reply.err, authoritykv.ErrResultUnknown) || reply.fallback || n.known[id].revision >= mover.Revision {
						t.Fatalf("unknown command was replayed or exposed: %+v", reply)
					}
				} else if reply.err != nil || reply.fallback || reply.owner != mover.Authority || n.known[id].revision != mover.Revision {
					t.Fatalf("confirmed command was not published once: %+v", reply)
				}
			}
		})
	}
}
