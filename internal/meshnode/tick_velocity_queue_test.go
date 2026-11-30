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
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func queueTickVelocity(t *testing.T, q *tickVelocityQueue, ctx context.Context,
	input authority.MotionVelocityInput,
) *tickVelocityRequest {
	t.Helper()
	request, err := q.enqueue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func queuedTickVelocityInput(id foundation.EntityID, name string) authority.MotionVelocityInput {
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	key, err := operationKey("command:", name, command)
	if err != nil {
		panic(err)
	}
	return authority.MotionVelocityInput{
		Command: command, Key: *key, Condition: entity.PublicUintCondition{Kind: "mover", Key: "can-move", NonZero: true},
	}
}

func TestTickVelocityQueueCancellationAndDuplicateOrder(t *testing.T) {
	q := newTickVelocityQueue()
	ctx := context.Background()
	canceled, cancel := context.WithCancel(ctx)
	old := queueTickVelocity(t, q, canceled, queuedTickVelocityInput(1, "before"))
	cancel()
	if reply := q.wait(old, time.Time{}); !errors.Is(reply.err, context.Canceled) || errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("cancel before dispatch: %+v", reply)
	}

	unknown, cancelUnknown := context.WithCancel(ctx)
	defer cancelUnknown()
	first := queueTickVelocity(t, q, unknown, queuedTickVelocityInput(1, "first"))
	second := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "second"))
	other := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(2, "other"))
	rows := []authority.Record{{Authority: mesh.Authority{Entity: 1}}, {Authority: mesh.Authority{Entity: 2}}}
	dispatched, fallback := q.claim(rows)
	if len(dispatched) != 2 || dispatched[0] != first || dispatched[1] != other || len(fallback) != 0 {
		t.Fatalf("duplicate target admitted out of order: dispatched=%v fallback=%v", dispatched, fallback)
	}
	cancelUnknown()
	if reply := q.wait(first, time.Time{}); !errors.Is(reply.err, context.Canceled) || !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("cancel after dispatch: %+v", reply)
	}
	if claims, _ := q.claim(rows); len(claims) != 0 {
		t.Fatal("duplicate target became eligible before unknown result settled")
	}
	q.complete(first, mesh.Authority{}, authoritykv.ErrResultUnknown)
	q.complete(other, rows[1].Authority, nil)
	if reply := q.wait(other, time.Time{}); reply.owner.Entity != 2 || reply.err != nil {
		t.Fatalf("successful independent target: %+v", reply)
	}

	dispatched, fallback = q.claim(rows)
	if len(dispatched) != 1 || dispatched[0] != second || len(fallback) != 0 {
		t.Fatalf("next request not dispatched after prior resolved: %v, %v", dispatched, fallback)
	}
	third := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "third"))
	q.resumeFallback(dispatched)
	if reply := q.wait(second, time.Time{}); !reply.fallback || reply.err != nil {
		t.Fatalf("known no-write should use scalar path: %+v", reply)
	}
	if claims, _ := q.claim(rows); len(claims) != 0 {
		t.Fatal("duplicate passed unfinished scalar fallback")
	}
	q.finishFallback(second)
	dispatched, fallback = q.claim(rows)
	if len(dispatched) != 1 || dispatched[0] != third || len(fallback) != 0 {
		t.Fatalf("third request did not follow scalar fallback: %v, %v", dispatched, fallback)
	}
	q.complete(third, rows[0].Authority, nil)
	if reply := q.wait(third, time.Time{}); reply.owner.Entity != 1 || reply.err != nil {
		t.Fatalf("third request completion: %+v", reply)
	}
}

func TestTickVelocityQueueWaitBoundPreservesTargetOrder(t *testing.T) {
	q := newTickVelocityQueue()
	ctx := context.Background()
	expired := time.Unix(1, 0)
	first := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "first"))
	second := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "second"))
	other := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(2, "other"))
	rows := []authority.Record{{Authority: mesh.Authority{Entity: 1}}, {Authority: mesh.Authority{Entity: 2}}}
	if q.claimExpired(second) {
		t.Fatal("expiry bypassed an older waiting request for the same target")
	}
	if reply := q.wait(first, expired); !reply.fallback || reply.err != nil {
		t.Fatalf("oldest request did not take the scalar path at expiry: %+v", reply)
	}
	if q.claimExpired(second) {
		t.Fatal("expiry bypassed an active scalar fallback")
	}
	dispatched, fallback := q.claim(rows)
	if len(dispatched) != 1 || dispatched[0] != other || len(fallback) != 0 {
		t.Fatalf("Tick claimed the expired request or its successor: %v %v", dispatched, fallback)
	}
	if q.claimExpired(other) {
		t.Fatal("expiry redispatched an in-flight Tick input")
	}
	q.complete(other, rows[1].Authority, nil)
	if reply := q.wait(other, expired); reply.owner != rows[1].Authority || reply.fallback || reply.err != nil {
		t.Fatalf("expiry did not preserve the confirmed Tick result: %+v", reply)
	}
	q.finishFallback(first)
	if reply := q.wait(second, expired); !reply.fallback || reply.err != nil {
		t.Fatalf("next request could not take the scalar path: %+v", reply)
	}
	q.finishFallback(second)
	if n, total := q.waitFallback.Load(), q.fallback.Load(); n != 2 || total != 2 {
		t.Fatalf("unexpected fallback counters: expired=%d total=%d", n, total)
	}
}

func TestTickVelocityQueueWaitBoundRespectsCancelAndClose(t *testing.T) {
	q := newTickVelocityQueue()
	ctx, cancel := context.WithCancel(context.Background())
	canceled := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "canceled"))
	cancel()
	expired := time.Unix(1, 0)
	if reply := q.wait(canceled, expired); reply.fallback || !errors.Is(reply.err, context.Canceled) ||
		errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("canceled queued input: %+v", reply)
	}

	inFlightCtx, cancelInFlight := context.WithCancel(context.Background())
	inFlight := queueTickVelocity(t, q, inFlightCtx, queuedTickVelocityInput(1, "in flight"))
	rows := []authority.Record{{Authority: mesh.Authority{Entity: 1}}}
	if dispatched, _ := q.claim(rows); len(dispatched) != 1 || dispatched[0] != inFlight {
		t.Fatalf("expected in-flight request: %v", dispatched)
	}
	cancelInFlight()
	if reply := q.wait(inFlight, expired); reply.fallback || !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("canceled in-flight input: %+v", reply)
	}
	closed := queueTickVelocity(t, q, context.Background(), queuedTickVelocityInput(2, "closed"))
	q.close()
	if reply := q.wait(closed, expired); reply.fallback || !errors.Is(reply.err, authoritykv.ErrUnavailable) {
		t.Fatalf("closed queued input: %+v", reply)
	}
	if n := q.waitFallback.Load(); n != 0 {
		t.Fatalf("canceled or stopped inputs used the scalar path: %d", n)
	}
}

func TestTickVelocityQueueBoundsAndClose(t *testing.T) {
	q := newTickVelocityQueue()
	ctx := context.Background()
	rows := make([]authority.Record, tickVelocityBacklog)
	requests := make([]*tickVelocityRequest, len(rows))
	for i := range rows {
		id := foundation.EntityID(i + 1)
		rows[i].Authority.Entity = id
		requests[i] = queueTickVelocity(t, q, ctx, queuedTickVelocityInput(id, "queued"))
	}
	dispatched, fallback := q.claim(rows)
	if len(dispatched) != tickVelocityLimit || len(fallback) != 0 {
		t.Fatalf("admitted %d requests for one Tick, fallback=%d", len(dispatched), len(fallback))
	}
	if _, err := q.enqueue(ctx, queuedTickVelocityInput(65, "full")); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("active requests must count against backlog: %v", err)
	}
	q.close()
	q.close()
	for i, request := range requests {
		reply := q.wait(request, time.Time{})
		if !errors.Is(reply.err, authoritykv.ErrUnavailable) || errors.Is(reply.err, authoritykv.ErrResultUnknown) != (i < tickVelocityLimit) {
			t.Fatalf("request %d closed: %+v", i, reply)
		}
	}
	if _, err := q.enqueue(ctx, queuedTickVelocityInput(66, "closed")); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("closed admission: %v", err)
	}
}

func TestStickyMotionTickVelocityPublishesOnlyConfirmedResults(t *testing.T) {
	for _, tc := range []struct {
		name        string
		loseACK     bool
		failPublish bool
	}{
		{name: "confirmed"},
		{name: "ack lost", loseACK: true},
		{name: "publish rejected", failPublish: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			backend := &gatedPrelockKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
			n := newTickFixtureWithPageGuards(t, backend, true, true, true)
			n.config.StickyMotionMarkerDelta = true
			n.config.StickyMotionTickVelocity = true
			n.tickVelocity = newTickVelocityQueue()
			spec := entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 1},
				Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}}}
			before, err := n.store.Create(ctx, n.identity(), spec)
			if err != nil {
				t.Fatal(err)
			}
			input := queuedTickVelocityInput(before.Authority.Entity, "mixed")
			request := queueTickVelocity(t, n.tickVelocity, ctx, input)
			backend.loseWrite.Store(tc.loseACK)
			if tc.failPublish {
				n.feed = meshreplica.NewFeed("", 1)
			}
			tickErr := n.tick(ctx)
			if (tickErr != nil) != (tc.loseACK || tc.failPublish) {
				t.Fatalf("unexpected Tick result: %v", tickErr)
			}
			reply := n.tickVelocity.wait(request, time.Time{})
			after := readTickMover(t, n, before.Authority.Entity)
			if after.State.Position.X != .002 || after.State.Velocity.X != 2 || after.State.Version != 3 {
				t.Fatalf("mixed Tick did not commit one input and step: %+v", after)
			}
			if success := n.tickVelocity.applied.Load(); tc.loseACK || tc.failPublish {
				if success != 0 || reply.fallback || !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
					t.Fatalf("unconfirmed input acknowledged or retried: %d, %+v", success, reply)
				}
				if tc.loseACK && n.known[before.Authority.Entity].revision >= after.Revision {
					t.Fatal("lost acknowledgement exposed unconfirmed motion")
				}
				if tc.failPublish && n.hasLocalReplica(before.Authority.Entity) {
					t.Fatal("rejected projection became visible")
				}
			} else if success != 1 || reply.owner != after.Authority || reply.err != nil ||
				!n.hasLocalReplica(before.Authority.Entity) || n.load.motionBatches.acknowledged.Load() != 1 {
				t.Fatalf("acknowledgement lacked projected state: %d, %+v", success, reply)
			}
			replayed, found, err := n.store.ResolveCommand(ctx, before.Authority.Entity, input.Key)
			if err != nil || !found || replayed.Revision != after.Revision {
				t.Fatalf("input receipt missing from authoritative Tick: %+v, %t, %v", replayed, found, err)
			}
		})
	}
}
