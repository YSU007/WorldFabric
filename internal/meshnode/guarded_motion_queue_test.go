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

func queueGuardInput(t *testing.T, q *guardedMotionQueue, ctx context.Context, id foundation.EntityID) *guardInput {
	t.Helper()
	input, err := q.enqueue(ctx, authority.GuardedMotionCommand{Command: entity.Command{
		Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return input
}

func waitGuardReply(t *testing.T, replies <-chan guardInputReply) guardInputReply {
	t.Helper()
	select {
	case reply := <-replies:
		return reply
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for queued guarded input")
		return guardInputReply{}
	}
}

func TestGuardedMotionQueueOrdersEntityHeads(t *testing.T) {
	var q guardedMotionQueue
	first := queueGuardInput(t, &q, context.Background(), 1)
	second := queueGuardInput(t, &q, context.Background(), 1)
	third := queueGuardInput(t, &q, context.Background(), 1)
	other := queueGuardInput(t, &q, context.Background(), 2)

	heads := q.candidates()
	if len(heads) != 2 || heads[0] != first || heads[1] != other {
		t.Fatal("sample did not return entity heads in arrival order")
	}
	if q.claimTick(second) || !q.claimTick(first) || q.claimTick(first) {
		t.Fatal("tick could bypass head or claim it twice")
	}
	heads = q.candidates()
	if len(heads) != 1 || heads[0] != other {
		t.Fatal("a same-entity successor appeared while its head was in flight")
	}
	q.finishTick(first, guardInputReply{})
	if !q.claimTick(second) || q.claimTick(third) {
		t.Fatal("queue skipped the same-entity successor")
	}
	q.finishTick(second, guardInputReply{})
	if !q.claimTick(third) {
		t.Fatal("third entry never became its entity head")
	}
}

func TestGuardedMotionQueueDistinguishesCancellationBeforeAndAfterDispatch(t *testing.T) {
	var q guardedMotionQueue
	for _, dispatch := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		input := queueGuardInput(t, &q, ctx, 1)
		follower := queueGuardInput(t, &q, context.Background(), 1)
		if dispatch && !q.claimTick(input) {
			t.Fatal("first input never entered tick")
		}
		cancel()
		scalarCalled := false
		reply := q.wait(input, 0, func(context.Context, authority.GuardedMotionCommand) (mesh.Authority, error) {
			scalarCalled = true
			return mesh.Authority{}, nil
		})
		if !errors.Is(reply.err, context.Canceled) || errors.Is(reply.err, authoritykv.ErrResultUnknown) != dispatch ||
			scalarCalled || q.claimTick(input) {
			t.Fatalf("wrong cancellation classification after dispatch=%t: %v", dispatch, reply.err)
		}
		if dispatch {
			if q.claimTick(follower) {
				t.Fatal("a disconnected handler released an in-flight write")
			}
			q.allowScalar(input)
		}
		if !q.claimTick(follower) {
			t.Fatal("follower did not proceed after release")
		}
		q.finishTick(follower, guardInputReply{})
	}
}

func TestGuardedMotionQueueKnownFailureReturnsToScalarOnce(t *testing.T) {
	var q guardedMotionQueue
	first := queueGuardInput(t, &q, context.Background(), 1)
	second := queueGuardInput(t, &q, context.Background(), 1)
	if !q.claimTick(first) {
		t.Fatal("could not claim input for tick")
	}
	replies := make(chan guardInputReply, 1)
	started := make(chan struct{})
	release := make(chan struct{})
	go func() {
		replies <- q.wait(first, time.Hour, func(context.Context, authority.GuardedMotionCommand) (mesh.Authority, error) {
			close(started)
			<-release
			return mesh.Authority{Entity: 1, Epoch: 9}, nil
		})
	}()
	q.allowScalar(first)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("known compare failure did not wake the scalar path")
	}
	if q.claimTick(first) || q.claimTick(second) {
		t.Fatal("tick reentered a request being processed by scalar")
	}
	q.allowScalar(first) // Late duplicate signal cannot dispatch it again.
	close(release)
	reply := waitGuardReply(t, replies)
	if reply.err != nil || reply.owner.Entity != 1 || reply.owner.Epoch != 9 || !q.claimTick(second) {
		t.Fatalf("scalar result or successor claim failed: %+v", reply)
	}
}

func TestGuardedMotionQueueUnknownCommitNeverFallsBack(t *testing.T) {
	var q guardedMotionQueue
	input := queueGuardInput(t, &q, context.Background(), 1)
	if !q.claimTick(input) {
		t.Fatal("could not claim input for tick")
	}
	q.finishTick(input, guardInputReply{err: authoritykv.ErrResultUnknown})
	reply := q.wait(input, 0, func(context.Context, authority.GuardedMotionCommand) (mesh.Authority, error) {
		t.Fatal("unknown commit reached scalar fallback")
		return mesh.Authority{}, nil
	})
	if !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown outcome changed: %v", reply.err)
	}
}

func TestGuardedMotionQueueBackpressure(t *testing.T) {
	var q guardedMotionQueue
	for i := range guardedMotionBacklog {
		queueGuardInput(t, &q, context.Background(), foundation.EntityID(i+1))
	}
	want := authority.GuardedMotionCommand{Command: entity.Command{Target: 99, Kind: entity.SetVelocity}}
	if input, err := q.enqueue(context.Background(), want); input != nil || !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("full queue admitted extra work: %v %v", input, err)
	}
	first := q.candidates()[0]
	if !q.claimTick(first) {
		t.Fatal("no forward progress with full queue")
	}
	q.finishTick(first, guardInputReply{})
	if _, err := q.enqueue(context.Background(), want); err != nil {
		t.Fatalf("release did not restore capacity: %v", err)
	}
}
