package meshnode

import (
	"context"
	"errors"
	"fmt"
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
	for _, tc := range []struct {
		limit int
		warm  int
		other int
	}{
		{limit: mesh.WideTickVelocityLimit, warm: 8, other: 8},
		{limit: mesh.ExtendedWideTickVelocityLimit, warm: 10, other: 9},
	} {
		t.Run(fmt.Sprint(tc.limit), func(t *testing.T) {
			testWideTickVelocityQueue(t, tc.limit, tc.warm, tc.other)
		})
	}
}

func testWideTickVelocityQueue(t *testing.T, limit, warmCount, otherCount int) {
	t.Helper()
	ctx := context.Background()
	q := newTickVelocityQueue(limit)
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
	for id := foundation.EntityID(1); id <= foundation.EntityID(limit+3); id++ {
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
	if len(warm) != warmCount || len(cold) != otherCount || len(fallback) != otherCount || warm[0] != active || len(q.pending) != 3 ||
		q.pending[0] != duplicate || q.pending[1].input.Command.Target != foundation.EntityID(limit+3) || q.pending[2] != laterActive {
		t.Fatalf("cold, warm and fallback did not share a FIFO allowance of %d requests", limit)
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

func TestWideTickVelocityLimitSubmitsThroughWorker(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int
		velocity  float64
		loseACK   bool
		cancelOne bool
	}{
		{name: "cold 24", limit: mesh.WideTickVelocityLimit},
		{name: "warm 24", limit: mesh.WideTickVelocityLimit, velocity: 1},
		{name: "warm 24 acknowledgement lost", limit: mesh.WideTickVelocityLimit, velocity: 1, loseACK: true},
		{name: "cold 28", limit: mesh.ExtendedWideTickVelocityLimit},
		{name: "cold 28 acknowledgement lost", limit: mesh.ExtendedWideTickVelocityLimit, loseACK: true},
		{name: "warm 28", limit: mesh.ExtendedWideTickVelocityLimit, velocity: 1},
		{name: "warm 28 acknowledgement lost", limit: mesh.ExtendedWideTickVelocityLimit, velocity: 1, loseACK: true},
		{name: "warm 28 concurrent cancellation", limit: mesh.ExtendedWideTickVelocityLimit, velocity: 1, cancelOne: true},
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
			n.config.StickyMotionTickVelocityLimit = tc.limit
			n.tickVelocity = newTickVelocityQueue(n.config.TickVelocityLimit())
			if tc.limit == mesh.ExtendedWideTickVelocityLimit {
				if err := n.store.EnableExtendedTickVelocityLimit(); err != nil {
					t.Fatal(err)
				}
			}
			activeCtx, cancelActive := context.WithCancel(ctx)
			defer cancelActive()
			var requests []*tickVelocityRequest
			for i := range tc.limit + 1 {
				row, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: tc.velocity},
					Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}}})
				if err != nil {
					t.Fatal(err)
				}
				requestCtx := ctx
				if i == 0 && tc.cancelOne {
					requestCtx = activeCtx
				}
				requests = append(requests, queueTickVelocity(t, n.tickVelocity, requestCtx, queuedTickVelocityInput(row.Authority.Entity, "wide-velocity")))
			}
			if tc.cancelOne {
				reply := make(chan tickVelocityReply, 1)
				go func() { reply <- n.tickVelocity.wait(requests[0], time.Time{}) }()
				backend.beforeFirst = func() {
					cancelActive()
					if canceled := <-reply; !errors.Is(canceled.err, authoritykv.ErrResultUnknown) || canceled.fallback {
						t.Fatalf("in-flight canceled request lost its unknown disposition: %+v", canceled)
					}
				}
			}
			backend.track, backend.loseNextAck = true, tc.loseACK
			if err := n.tick(ctx); (err != nil) != tc.loseACK || errors.Is(err, authoritykv.ErrResultUnknown) != tc.loseACK || backend.attempts != 1 {
				t.Fatalf("wide Tick used %d write attempts: %v", backend.attempts, err)
			}
			confirmed := uint64(tc.limit)
			if tc.loseACK {
				confirmed = 0
			}
			if n.tickVelocity.applied.Load() != confirmed ||
				len(n.tickVelocity.pending) != 1 || n.tickVelocity.pending[0] != requests[tc.limit] {
				t.Fatalf("an input was lost or more than %d were admitted", tc.limit)
			}
			for _, request := range requests[:tc.limit] {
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
			if !strings.Contains(metrics.String(), fmt.Sprintf("\ndwe_world_motion_tick_velocity_limit %d\n", tc.limit)) {
				t.Fatal("gauge does not expose the active queue limit")
			}
		})
	}
}

func TestExtendedColdTickVelocityOverBudgetReleasesEachRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	backend := &coldTickTestKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
	n := newTickFixtureWithPageWidth(t, backend, true, true, true, true, true)
	n.config.StickyMotionMarkerDelta = true
	n.config.StickyMotionLargePageGuardBatch = true
	n.config.StickyMotionTickVelocity = true
	n.config.StickyMotionColdVelocityBatch = true
	n.config.StickyMotionTickVelocityLimit = mesh.ExtendedWideTickVelocityLimit
	n.tickVelocity = newTickVelocityQueue(n.config.TickVelocityLimit())
	if err := n.store.EnableExtendedTickVelocityLimit(); err != nil {
		t.Fatal(err)
	}
	var requests []*tickVelocityRequest
	for i := range mesh.ExtendedWideTickVelocityLimit {
		if _, err := n.store.RaiseEntityIDFloor(ctx, foundation.EntityID(i*authority.WideMotionPageWidth)); err != nil {
			t.Fatal(err)
		}
		r := coldTickRecord(t, n, 0)
		request := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(r.Authority.Entity, "sparse-cold"))
		requests = append(requests, request)
	}
	backend.track = true
	if err := n.tick(ctx); err != nil || backend.attempts != 0 || n.tickVelocity.fallback.Load() != mesh.ExtendedWideTickVelocityLimit {
		t.Fatalf("oversized cold cohort issued a write or retained requests: writes=%d fallback=%d err=%v",
			backend.attempts, n.tickVelocity.fallback.Load(), err)
	}
	for _, request := range requests {
		reply := n.tickVelocity.wait(request, time.Time{})
		input := request.input
		if !reply.fallback || reply.err != nil {
			t.Fatalf("cold request lost its release to the scalar path: %+v", reply)
		}
		if found, err := n.store.LookupReceipt(ctx, input.Command.Target, input.Key); err != nil || found {
			t.Fatalf("released request had a receipt: found=%t err=%v", found, err)
		}
		if _, err := n.commandVelocityLocal(ctx, input.Command, input.Key, nil, &input.Condition); err != nil {
			t.Fatal(err)
		}
		n.tickVelocity.finishFallback(request)
		after, found, err := n.store.ResolveCommand(ctx, input.Command.Target, input.Key)
		if err != nil || !found || after.State.Version != 2 || after.State.Velocity != input.Command.Vector {
			t.Fatalf("released command did not commit once: %+v found=%t err=%v", after.State, found, err)
		}
	}
	if backend.attempts != mesh.ExtendedWideTickVelocityLimit {
		t.Fatalf("expected one scalar write for each released request, got %d", backend.attempts)
	}
}
