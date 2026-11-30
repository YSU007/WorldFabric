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
	"distributed_world_engine/protocol/mesh"
)

type coldTickTestKV struct {
	prelockStore
	track       bool
	attempts    int
	rejectNext  bool
	loseNextAck bool
	beforeFirst func()
	afterFirst  func()
}

func (kv *coldTickTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if kv.track {
		kv.attempts++
		if kv.beforeFirst != nil && kv.attempts == 1 {
			kv.beforeFirst()
		}
		if kv.rejectNext {
			kv.rejectNext = false
			return false, 0, nil
		}
	}
	applied, revision, err := kv.prelockStore.TransactRevision(ctx, checks, writes)
	if kv.track && applied && err == nil {
		if kv.afterFirst != nil && kv.attempts == 1 {
			kv.afterFirst()
		}
		if kv.loseNextAck {
			kv.loseNextAck = false
			return false, 0, authoritykv.ErrResultUnknown
		}
	}
	return applied, revision, err
}

func newColdTickTestNode(t *testing.T) (*Node, *coldTickTestKV) {
	t.Helper()
	backend := &coldTickTestKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
	n := newTickFixtureWithPageWire(t, backend, true, true, true, true)
	n.config.StickyMotionMarkerDelta = true
	n.config.StickyMotionScalarColdInventory = true
	n.config.StickyMotionGuardReuseRebase = true
	n.config.StickyMotionTickVelocity = true
	n.config.StickyMotionColdVelocityBatch = true
	n.tickVelocity = newTickVelocityQueue(tickVelocityLimit)
	return n, backend
}

func coldTickRecord(t *testing.T, n *Node, velocity float64) authority.Record {
	t.Helper()
	row, err := n.store.Create(context.Background(), n.identity(), entity.Spec{
		Kind: "mover", Velocity: foundation.Vec2{X: velocity},
		Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.install(row); err != nil {
		t.Fatal(err)
	}
	return row
}

func TestColdVelocityTickStartsWithoutAMotionWriter(t *testing.T) {
	for _, tc := range []struct {
		name         string
		reject, lose bool
	}{
		{name: "confirmed"},
		{name: "known conflict uses same scalar command", reject: true},
		{name: "lost acknowledgement is terminal", lose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			n, backend := newColdTickTestNode(t)
			var requests []*tickVelocityRequest
			for range 2 {
				row := coldTickRecord(t, n, 0)
				requests = append(requests, queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(row.Authority.Entity, "first-input")))
			}
			// Match the Worker having already cached the stationary roster.
			if _, _, _, err := n.workIndex.ListForCompactMotionWorkerTick(ctx, n.member, true); err != nil {
				t.Fatal(err)
			}
			backend.track, backend.rejectNext, backend.loseNextAck = true, tc.reject, tc.lose
			backend.afterFirst = func() {
				for _, request := range requests {
					if len(request.done) != 0 {
						t.Fatal("cold command was acknowledged before projection")
					}
				}
			}
			err := n.tick(ctx)
			if (err != nil) != tc.lose || tc.lose && !errors.Is(err, authoritykv.ErrResultUnknown) || backend.attempts != 1 {
				t.Fatalf("expected only one submission: attempts=%d err=%v", backend.attempts, err)
			}
			for _, request := range requests {
				input := request.input
				id := input.Command.Target
				reply := n.tickVelocity.wait(request, time.Time{})
				if tc.reject {
					if !reply.fallback || reply.err != nil || readTickMover(t, n, id).State.Velocity.X != 0 {
						t.Fatalf("known no-write was not released to scalar: %+v", reply)
					}
					if _, err := n.commandVelocityLocal(ctx, input.Command, input.Key, nil, &input.Condition); err != nil {
						t.Fatal(err)
					}
					n.tickVelocity.finishFallback(request)
				} else if tc.lose {
					if reply.fallback || !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
						t.Fatalf("unknown command was released or acknowledged: %+v", reply)
					}
				} else if reply.fallback || reply.err != nil || reply.owner.Entity != id {
					t.Fatalf("confirmed cold input: %+v", reply)
				}
				row := readTickMover(t, n, id)
				_, found, err := n.store.ResolveCommand(ctx, id, input.Key)
				published := n.known[id].revision == row.Revision
				if err != nil || !found || row.State.Position.X != 0 || row.State.Velocity.X != 2 || row.State.Version != 2 ||
					published != !tc.lose {
					t.Fatalf("input changed position, lost its receipt, or published an unknown outcome: %+v found=%t err=%v", row, found, err)
				}
			}
			if !tc.reject && backend.attempts != 1 {
				t.Fatal("a submitted command was replayed through scalar")
			}
			if err := n.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if row := readTickMover(t, n, 1); row.State.Position.X != .002 || row.State.Version != 3 {
				t.Fatalf("next Tick did not move the newly active entity once: %+v", row.State)
			}
		})
	}
}

func TestColdVelocityTickCanOmitCanceledClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, backend := newColdTickTestNode(t)
	coldTickRecord(t, n, 1)
	first, second := coldTickRecord(t, n, 0), coldTickRecord(t, n, 0)
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	a := queueTickVelocity(t, n.tickVelocity, firstCtx, queuedTickVelocityInput(first.Authority.Entity, "canceled-before-cold-send"))
	b := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(second.Authority.Entity, "uncanceled"))
	backend.track = true
	backend.afterFirst = cancelFirst // A confirmed warm commit, before the cold cohort is submitted.
	if err := n.tick(ctx); err != nil || backend.attempts != 2 {
		t.Fatalf("warm and filtered cold batches should each submit once: attempts=%d err=%v", backend.attempts, err)
	}
	if canceled, live := n.tickVelocity.wait(a, time.Time{}), n.tickVelocity.wait(b, time.Time{}); canceled.fallback ||
		!errors.Is(canceled.err, context.Canceled) || live.err != nil || live.owner.Entity != second.Authority.Entity {
		t.Fatalf("partial request cancel did not isolate the admitted request: canceled=%+v live=%+v", canceled, live)
	}
	if row := readTickMover(t, n, first.Authority.Entity); row.Revision != first.Revision || row.State.Velocity.X != 0 {
		t.Fatalf("canceled request reached the transaction: %+v", row)
	}
	if _, found, err := n.store.ResolveCommand(ctx, first.Authority.Entity, a.input.Key); err != nil || found {
		t.Fatalf("canceled request installed a receipt: %t %v", found, err)
	}
}

func TestColdVelocityCASRejectsConcurrentTimerAndMemberWhoLeft(t *testing.T) {
	for _, retire := range []bool{false, true} {
		name := "new timer between snapshot and commit"
		if retire {
			name = "retired incarnation between snapshot and commit"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			n, backend := newColdTickTestNode(t)
			row := coldTickRecord(t, n, 0)
			request := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(row.Authority.Entity, "race"))
			backend.track = true
			backend.beforeFirst = func() {
				if retire {
					if err := n.store.Detach(ctx, n.identity()); err != nil {
						t.Fatal(err)
					}
					return
				}
				timer := authority.Timer{ID: "future", At: time.Now().Add(time.Hour),
					Command: entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity}}
				if _, err := n.store.Commit(ctx, n.identity(), row, authority.Update{State: row.State, Timers: []authority.Timer{timer}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := n.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if reply := n.tickVelocity.wait(request, time.Time{}); !reply.fallback || reply.err != nil {
				t.Fatalf("definitive CAS rejection did not release the guard: %+v", reply)
			}
			n.tickVelocity.finishFallback(request)
			if latest := readTickMover(t, n, row.Authority.Entity); latest.State.Velocity.X != 0 || (!retire && len(latest.Timers) != 1) {
				t.Fatalf("stale batch wrote authority or discarded a concurrent timer: %+v", latest)
			}
			if found, err := n.store.LookupReceipt(ctx, row.Authority.Entity, request.input.Key); err != nil || found {
				t.Fatalf("rejected CAS installed a receipt: %t %v", found, err)
			}
		})
	}
}

func TestColdVelocitySharesTickQueueBudget(t *testing.T) {
	q := newTickVelocityQueue(tickVelocityLimit)
	var records []authority.Record
	for i := 1; i <= tickVelocityLimit+1; i++ {
		id := foundation.EntityID(i)
		queueTickVelocity(t, q, context.Background(), queuedTickVelocityInput(id, "budget"))
		records = append(records, authority.Record{Authority: mesh.Authority{Entity: id}})
	}
	warm, cold, fallback := q.claimForTick(records, func(r authority.Record) bool {
		return r.Authority.Entity%3 == 1
	}, func(r authority.Record) bool {
		return r.Authority.Entity%3 == 2
	})
	if len(warm)+len(cold)+len(fallback) != tickVelocityLimit || len(cold) == 0 || len(warm) == 0 || len(fallback) == 0 ||
		len(q.pending) != 1 || q.pending[0].input.Command.Target != foundation.EntityID(tickVelocityLimit+1) {
		t.Fatal("the stationary lane increased the shared per-Tick admission budget")
	}
}

func TestColdVelocityStopRespectsTheGuardedEntityQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, _ := newColdTickTestNode(t)
	row := coldTickRecord(t, n, 0)
	id := row.Authority.Entity
	start := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(id, "start"))
	stop := queuedTickVelocityInput(id, "stop")
	stop.Command.Vector = foundation.Vec2{}
	key, err := operationKey("command:", "stop", stop.Command)
	if err != nil {
		t.Fatal(err)
	}
	stop.Key = *key
	stopped := make(chan error, 1)
	go func() {
		_, err := n.submitTickVelocity(ctx, mesh.GuardedVelocityRequest{
			CommandRequest: mesh.CommandRequest{ID: "stop", Command: stop.Command}, Condition: stop.Condition,
		}, stop.Key)
		stopped <- err
	}()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for n.tickVelocity.queued.Load() < 2 {
		select {
		case err := <-stopped:
			t.Fatalf("zero velocity bypassed the start queue: %v", err)
		case <-poll.C:
		case <-ctx.Done():
			t.Fatal("zero velocity did not reach the queue")
		}
	}
	resumed := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(id, "resume"))
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if reply := n.tickVelocity.wait(start, time.Time{}); reply.err != nil || reply.owner.Entity != id {
		t.Fatalf("start reply: %+v", reply)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("stop did not use scalar fallback after the start")
	}
	if latest := readTickMover(t, n, id); latest.State.Velocity.X != 0 || len(resumed.done) != 0 {
		t.Fatalf("resume overtook stop: %+v", latest.State)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if reply := n.tickVelocity.wait(resumed, time.Time{}); reply.err != nil || reply.owner.Entity != id {
		t.Fatalf("resume reply: %+v", reply)
	}
	if latest := readTickMover(t, n, id); latest.State.Velocity.X != 2 {
		t.Fatalf("new resume did not start the stopped entity: %+v", latest.State)
	}
}
