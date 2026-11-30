package meshnode

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestWideTickVelocityLimitSharesQueueAndProtectsActiveEntity(t *testing.T) {
	ctx := context.Background()
	q := newTickVelocityQueue(mesh.WideTickVelocityLimit)
	first := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "first"))
	duplicate := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "later"))
	if q.claimExpired(duplicate) || !q.claimExpired(first) {
		t.Fatal("deadline takeover overtook the older request for one entity")
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	canceled := queueTickVelocity(t, q, canceledCtx, queuedTickVelocityInput(2, "cancel-before-claim"))
	cancel()
	activeCtx, cancelActive := context.WithCancel(ctx)
	defer cancelActive()
	var records []authority.Record
	var active *tickVelocityRequest
	for id := foundation.EntityID(1); id <= mesh.WideTickVelocityLimit+3; id++ {
		records = append(records, authority.Record{Authority: mesh.Authority{Entity: id}})
		if id == 3 {
			active = queueTickVelocity(t, q, activeCtx, queuedTickVelocityInput(id, "cancel-after-claim"))
		} else if id > 3 {
			queueTickVelocity(t, q, ctx, queuedTickVelocityInput(id, "other"))
		}
	}
	laterActive := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(3, "same-in-flight-entity"))
	warm, cold, fallback := q.claimForTick(records, func(record authority.Record) bool {
		return record.Authority.Entity%3 == 0
	}, func(record authority.Record) bool {
		return record.Authority.Entity%3 == 1
	})
	if len(warm) != 8 || len(cold) != 8 || len(fallback) != 8 || warm[0] != active || len(q.pending) != 3 ||
		q.pending[0] != duplicate || q.pending[1].input.Command.Target != 27 || q.pending[2] != laterActive {
		t.Fatal("cold, warm and fallback did not consume one shared FIFO allowance of 24 requests")
	}
	for _, lane := range [][]*tickVelocityRequest{warm, cold, fallback} {
		if !slices.IsSortedFunc(lane, func(a, b *tickVelocityRequest) int {
			return int(a.input.Command.Target) - int(b.input.Command.Target)
		}) {
			t.Fatal("admission reordered requests within one lane")
		}
	}
	if reply := q.wait(canceled, time.Time{}); !errors.Is(reply.err, context.Canceled) || errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("waiting cancellation occupied a slot: %+v", reply)
	}
	cancelActive()
	if reply := q.wait(active, time.Time{}); !errors.Is(reply.err, authoritykv.ErrResultUnknown) || q.claimExpired(laterActive) {
		t.Fatalf("cancellation after dispatch released an unresolved entity: %+v", reply)
	}
	q.complete(active, mesh.Authority{}, authoritykv.ErrResultUnknown)
	q.finishFallback(first)
	if !q.claimExpired(laterActive) || !q.claimExpired(duplicate) {
		t.Fatal("a resolved guard did not release the next same-entity request")
	}
}

func TestWideTickVelocityLimitSubmitsTwentyFourThroughWorker(t *testing.T) {
	for _, tc := range []struct {
		name     string
		velocity float64
		loseACK  bool
	}{
		{name: "cold"},
		{name: "warm", velocity: 1},
		{name: "warm acknowledgement lost", velocity: 1, loseACK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			backend := &coldTickTestKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
			n := newTickFixtureWithPageWidth(t, backend, true, true, true, true, true)
			n.config.StickyMotionMarkerDelta = true
			n.config.StickyMotionLargePageGuardBatch = true
			n.config.StickyMotionTickVelocity = true
			n.config.StickyMotionColdVelocityBatch = true
			n.config.StickyMotionTickVelocityLimit = mesh.WideTickVelocityLimit
			n.tickVelocity = newTickVelocityQueue(n.config.TickVelocityLimit())
			var requests []*tickVelocityRequest
			for range mesh.WideTickVelocityLimit + 1 {
				row, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: tc.velocity},
					Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}}})
				if err != nil {
					t.Fatal(err)
				}
				requests = append(requests, queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(row.Authority.Entity, "wide-velocity")))
			}
			backend.track, backend.loseNextAck = true, tc.loseACK
			if err := n.tick(ctx); (err != nil) != tc.loseACK || errors.Is(err, authoritykv.ErrResultUnknown) != tc.loseACK || backend.attempts != 1 {
				t.Fatalf("wide Tick used %d write attempts: %v", backend.attempts, err)
			}
			confirmed := uint64(mesh.WideTickVelocityLimit)
			if tc.loseACK {
				confirmed = 0
			}
			if n.tickVelocity.applied.Load() != confirmed ||
				len(n.tickVelocity.pending) != 1 || n.tickVelocity.pending[0] != requests[mesh.WideTickVelocityLimit] {
				t.Fatal("an input was lost or more than 24 were admitted")
			}
			for _, request := range requests[:mesh.WideTickVelocityLimit] {
				reply := n.tickVelocity.wait(request, time.Time{})
				id := request.input.Command.Target
				if reply.fallback || (reply.err != nil) != tc.loseACK || errors.Is(reply.err, authoritykv.ErrResultUnknown) != tc.loseACK ||
					(!tc.loseACK && reply.owner.Entity != id) {
					t.Fatalf("unexpected velocity reply: %+v", reply)
				}
				if found, err := n.store.LookupReceipt(ctx, id, request.input.Key); err != nil || !found {
					t.Fatalf("submitted velocity is not recoverable by command ID: %t %v", found, err)
				}
			}
			var metrics strings.Builder
			n.tickVelocity.writeMetrics(&metrics)
			if !strings.Contains(metrics.String(), "\ndwe_world_motion_tick_velocity_limit 24\n") {
				t.Fatal("gauge does not expose the active queue limit")
			}
		})
	}
}
