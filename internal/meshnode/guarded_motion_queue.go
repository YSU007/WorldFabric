package meshnode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const guardedMotionBacklog = 64

type guardInputState uint8

const (
	guardWaiting guardInputState = iota
	guardInTick
	guardScalarReady
	guardInScalar
	guardFinished
)

type guardInput struct {
	ctx         context.Context
	op          authority.GuardedMotionCommand
	head        chan struct{}
	done        chan struct{}
	scalarReady chan struct{}
	state       guardInputState
	reply       guardInputReply
}

type guardInputReply struct {
	owner mesh.Authority
	err   error
}

// guardedMotionQueue is owned per Worker. A Tick snapshots heads without
// reserving them, then claims only the requests it can prove with its sample.
// Queue locks never protect storage calls or the Worker's motion lock.
type guardedMotionQueue struct {
	mu      sync.Mutex
	pending []*guardInput

	enqueued atomic.Uint64
	full     atomic.Uint64
	attached atomic.Uint64
	scalar   atomic.Uint64
	applied  atomic.Uint64
	unknown  atomic.Uint64
}

func (q *guardedMotionQueue) enqueue(ctx context.Context, op authority.GuardedMotionCommand) (*guardInput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == guardedMotionBacklog {
		q.full.Add(1)
		return nil, authoritykv.ErrUnavailable
	}
	op.Command.Component.Data = bytes.Clone(op.Command.Component.Data)
	input := &guardInput{
		ctx: ctx, op: op, head: make(chan struct{}),
		done: make(chan struct{}), scalarReady: make(chan struct{}, 1),
	}
	if !slices.ContainsFunc(q.pending, func(queued *guardInput) bool {
		return queued.op.Command.Target == op.Command.Target
	}) {
		close(input.head)
	}
	q.pending = append(q.pending, input)
	q.enqueued.Add(1)
	return input, nil
}

func (q *guardedMotionQueue) candidates() []*guardInput {
	q.mu.Lock()
	defer q.mu.Unlock()
	seen := make(map[foundation.EntityID]struct{}, len(q.pending))
	var heads []*guardInput
	for _, input := range q.pending {
		id := input.op.Command.Target
		if _, queued := seen[id]; queued {
			continue
		}
		seen[id] = struct{}{}
		if input.state == guardWaiting && input.ctx.Err() == nil {
			heads = append(heads, input)
		}
	}
	return heads
}

func (q *guardedMotionQueue) claimTick(input *guardInput) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if input.state != guardWaiting || input.ctx.Err() != nil {
		return false
	}
	select {
	case <-input.head:
		input.state = guardInTick
		q.attached.Add(1)
		return true
	default:
		return false
	}
}

// allowScalar is used only after the Tick knows no part of its transaction
// applied. A lost or contradictory commit acknowledgement instead finishes
// the request with the original unknown-result error.
func (q *guardedMotionQueue) allowScalar(input *guardInput) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if input.state != guardInTick {
		return
	}
	if err := input.ctx.Err(); err != nil {
		q.finishLocked(input, guardInputReply{err: err})
		return
	}
	input.state = guardScalarReady
	input.scalarReady <- struct{}{}
}

func (q *guardedMotionQueue) finishTick(input *guardInput, reply guardInputReply) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if input.state == guardInTick {
		if reply.err == nil {
			q.applied.Add(1)
		} else if errors.Is(reply.err, authoritykv.ErrResultUnknown) {
			q.unknown.Add(1)
		}
		q.finishLocked(input, reply)
	}
}

func (q *guardedMotionQueue) claimScalar(input *guardInput) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if input.ctx.Err() != nil || (input.state != guardWaiting && input.state != guardScalarReady) {
		return false
	}
	input.state = guardInScalar
	q.scalar.Add(1)
	return true
}

func (q *guardedMotionQueue) wait(input *guardInput, delay time.Duration,
	scalar func(context.Context, authority.GuardedMotionCommand) (mesh.Authority, error),
) guardInputReply {
	select {
	case <-input.head:
	case <-input.ctx.Done():
		return q.cancel(input)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-input.done:
			return input.reply
		case <-input.ctx.Done():
			return q.cancel(input)
		case <-timer.C:
		case <-input.scalarReady:
		}
		if q.claimScalar(input) {
			owner, err := scalar(input.ctx, input.op)
			reply := guardInputReply{owner: owner, err: err}
			q.mu.Lock()
			q.finishLocked(input, reply)
			q.mu.Unlock()
			return reply
		}
	}
}

func (q *guardedMotionQueue) cancel(input *guardInput) guardInputReply {
	q.mu.Lock()
	defer q.mu.Unlock()
	switch input.state {
	case guardFinished:
		return input.reply
	case guardInTick, guardInScalar:
		return guardInputReply{err: errors.Join(authoritykv.ErrResultUnknown, input.ctx.Err())}
	default:
		reply := guardInputReply{err: input.ctx.Err()}
		q.finishLocked(input, reply)
		return reply
	}
}

func (q *guardedMotionQueue) finishLocked(input *guardInput, reply guardInputReply) {
	index := slices.Index(q.pending, input)
	if index < 0 {
		return
	}
	q.pending = slices.Delete(q.pending, index, index+1)
	input.state, input.reply = guardFinished, reply
	close(input.done)
	select {
	case <-input.head:
		for _, next := range q.pending[index:] {
			if next.op.Command.Target == input.op.Command.Target {
				close(next.head)
				break
			}
		}
	default:
	}
}

func (q *guardedMotionQueue) writeMetrics(out io.Writer) {
	fmt.Fprint(out, "# HELP dwe_world_guarded_motion_total Guarded input admission and outcome counts.\n# TYPE dwe_world_guarded_motion_total counter\n")
	for _, metric := range [...]struct {
		name  string
		count *atomic.Uint64
	}{
		{"enqueued", &q.enqueued},
		{"full", &q.full},
		{"attached", &q.attached},
		{"scalar", &q.scalar},
		{"applied", &q.applied},
		{"unknown", &q.unknown},
	} {
		fmt.Fprintf(out, "dwe_world_guarded_motion_total{outcome=%q} %d\n", metric.name, metric.count.Load())
	}
}
