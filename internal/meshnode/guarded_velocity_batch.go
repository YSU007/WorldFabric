package meshnode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	guardedVelocityBacklog = 64
	guardedVelocityBudget  = 2 * time.Second
	guardedVelocityPoll    = time.Millisecond
)

const (
	queuedGuardedVelocity uint32 = iota
	dispatchedGuardedVelocity
	canceledGuardedVelocity
)

type guardedVelocityQueue struct {
	incoming chan *guardedVelocityRequest
	done     chan struct{}
	attempts atomic.Uint64
	items    atomic.Uint64
	fallback atomic.Uint64
	singles  atomic.Uint64
	full     atomic.Uint64
}

type guardedVelocityRequest struct {
	ctx   context.Context
	op    authority.GuardedVelocityBatchOperation
	done  chan guardedVelocityReply
	state atomic.Uint32
}

func (r *guardedVelocityRequest) cancel(err error) error {
	r.state.CompareAndSwap(queuedGuardedVelocity, canceledGuardedVelocity)
	if r.state.Load() == dispatchedGuardedVelocity {
		return errors.Join(authoritykv.ErrResultUnknown, err)
	}
	return err
}

func (r *guardedVelocityRequest) dispatch() bool {
	return r.ctx.Err() == nil && r.state.CompareAndSwap(queuedGuardedVelocity, dispatchedGuardedVelocity)
}

type guardedVelocityReply struct {
	owner mesh.Authority
	err   error
}

func newGuardedVelocityQueue() *guardedVelocityQueue {
	return &guardedVelocityQueue{
		incoming: make(chan *guardedVelocityRequest, guardedVelocityBacklog),
		done:     make(chan struct{}),
	}
}

func (n *Node) submitGuardedVelocity(ctx context.Context, command entity.Command, key authority.CommandKey,
	condition entity.PublicUintCondition,
) (mesh.Authority, error) {
	q := n.guardedVelocity
	if q == nil {
		return n.commandVelocityLocal(ctx, command, key, nil, &condition)
	}
	if err := ctx.Err(); err != nil {
		return mesh.Authority{}, err
	}
	select {
	case <-q.done:
		return mesh.Authority{}, authoritykv.ErrUnavailable
	default:
	}
	// The queue can retain the request beyond its HTTP handler.
	command.Component.Data = bytes.Clone(command.Component.Data)
	request := &guardedVelocityRequest{
		ctx: ctx, op: authority.GuardedVelocityBatchOperation{Command: command, Key: key, Condition: condition},
		done: make(chan guardedVelocityReply, 1),
	}
	select {
	case q.incoming <- request:
	case <-ctx.Done():
		return mesh.Authority{}, ctx.Err()
	default:
		q.full.Add(1)
		return mesh.Authority{}, authoritykv.ErrUnavailable
	}
	var stopped error
	select {
	case reply := <-request.done:
		return reply.owner, reply.err
	case <-ctx.Done():
		stopped = ctx.Err()
	case <-q.done:
		stopped = authoritykv.ErrUnavailable
	}
	select {
	case reply := <-request.done:
		return reply.owner, reply.err
	default:
		return mesh.Authority{}, request.cancel(stopped)
	}
}

func (n *Node) runGuardedVelocity(ctx context.Context) {
	q := n.guardedVelocity
	defer close(q.done)
	var pending *guardedVelocityRequest
	for ctx.Err() == nil {
		first := pending
		pending = nil
		if first == nil {
			select {
			case <-ctx.Done():
				return
			case first = <-q.incoming:
			}
		}
		if first.ctx.Err() != nil {
			continue
		}
		var requests [authority.MaxGuardedVelocityBatch]*guardedVelocityRequest
		requests[0] = first
		batch := requests[:1]
	drain:
		for range authority.MaxGuardedVelocityBatch - 1 {
			select {
			case next := <-q.incoming:
				if next.ctx.Err() != nil {
					continue
				}
				if slices.ContainsFunc(batch, func(r *guardedVelocityRequest) bool { return r.op.Command.Target == next.op.Command.Target }) {
					// Preserve per-entity order without a second pending queue.
					pending = next
					break drain
				}
				batch = append(batch, next)
			default:
				break drain
			}
		}
		n.writeGuardedVelocityCohort(ctx, batch)
	}
}

func (n *Node) writeGuardedVelocityCohort(ctx context.Context, requests []*guardedVelocityRequest) {
	ctx, cancel := context.WithTimeout(ctx, guardedVelocityBudget)
	defer cancel()
	var ids [authority.MaxGuardedVelocityBatch]foundation.EntityID
	for i, request := range requests {
		ids[i] = request.op.Command.Target
	}
	unlock, err := n.lockGuardedVelocity(ctx, ids[:len(requests)])
	if err != nil {
		for _, request := range requests {
			request.done <- guardedVelocityReply{err: err}
		}
		return
	}
	live := requests[:0]
	var ops [authority.MaxGuardedVelocityBatch]authority.GuardedVelocityBatchOperation
	for _, request := range requests {
		if request.dispatch() {
			ops[len(live)] = request.op
			live = append(live, request)
		}
	}
	requests = live
	q := n.guardedVelocity
	if len(requests) <= 1 {
		if len(requests) == 1 {
			q.singles.Add(1)
			reply := n.commitQueuedGuardedVelocity(ctx, requests[0])
			requests[0].done <- reply
		}
		unlock()
		return
	}
	q.attempts.Add(1)
	q.items.Add(uint64(len(requests)))
	results, err := n.store.CommitGuardedVelocityBatch(ctx, n.identity(), n.member.Cell, ops[:len(requests)])
	var installErr error
	if err == nil {
		if len(results) != len(requests) {
			err = authoritykv.ErrResultUnknown
		} else {
			var installed [authority.MaxGuardedVelocityBatch]authority.Record
			rows := installed[:0]
			for _, item := range results {
				if item.Err == nil && !item.Replayed {
					rows = append(rows, item.Record)
				}
			}
			if len(rows) != 0 {
				if failure := n.install(rows...); failure != nil {
					installErr = errors.Join(authoritykv.ErrResultUnknown, failure)
				}
			}
		}
	}
	unlock()
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) &&
		(errors.Is(err, authority.ErrGuardedVelocityBatchLimit) || errors.Is(err, authority.ErrConflict)) {
		q.fallback.Add(1)
		for _, request := range requests {
			n.retryQueuedGuardedVelocity(ctx, request)
		}
		return
	}
	for i, request := range requests {
		reply := guardedVelocityReply{err: err}
		if err == nil {
			item := results[i]
			reply.err = item.Err
			if item.Err == nil {
				reply.owner = item.Record.Authority
				if !item.Replayed {
					reply.err = installErr
				}
			}
		}
		request.done <- reply
	}
}

func (n *Node) retryQueuedGuardedVelocity(ctx context.Context, request *guardedVelocityRequest) {
	if err := request.ctx.Err(); err != nil {
		request.done <- guardedVelocityReply{err: err}
		return
	}
	unlock, err := n.lockGuardedVelocity(ctx, []foundation.EntityID{request.op.Command.Target})
	if err != nil {
		request.done <- guardedVelocityReply{err: err}
		return
	}
	defer unlock()
	// This path follows a proved no-write result. A canceled caller does
	// not need a fresh store operation after waiting for its locks.
	if err := request.ctx.Err(); err != nil {
		request.done <- guardedVelocityReply{err: err}
		return
	}
	request.done <- n.commitQueuedGuardedVelocity(ctx, request)
}

func (n *Node) commitQueuedGuardedVelocity(ctx context.Context, request *guardedVelocityRequest) guardedVelocityReply {
	op := &request.op
	owner, err := n.commitLocalVelocity(ctx, op.Command, op.Key, nil, &op.Condition)
	if err != nil && owner.Entity != 0 {
		err = errors.Join(authoritykv.ErrResultUnknown, err)
	}
	return guardedVelocityReply{owner: owner, err: err}
}

// Queue-only acquisition bounds shutdown and the time requests can wait for
// a slow entity or tick. Keep the same order as ordinary command writers.
func (n *Node) lockGuardedVelocity(ctx context.Context, ids []foundation.EntityID) (func(), error) {
	var stripeIDs [authority.MaxGuardedVelocityBatch]int
	for i, id := range ids {
		stripeIDs[i] = int(uint64(id) % authorityWriteStripes)
	}
	stripes := stripeIDs[:len(ids)]
	slices.Sort(stripes)
	stripes = slices.Compact(stripes)
	unlockStripes := func(held []int) {
		for _, stripe := range held {
			n.authorityWrites[stripe].Unlock()
		}
	}
	for i, stripe := range stripes {
		if err := waitGuardedVelocityLock(ctx, n.authorityWrites[stripe].TryLock); err != nil {
			unlockStripes(stripes[:i])
			return nil, err
		}
	}
	waitStart := time.Now()
	if err := waitGuardedVelocityLock(ctx, n.motionMu.TryRLock); err != nil {
		unlockStripes(stripes)
		return nil, err
	}
	n.load.motionLockWait[motionLockCommand].observe(time.Since(waitStart))
	return func() {
		n.motionMu.RUnlock()
		unlockStripes(stripes)
	}, nil
}

func waitGuardedVelocityLock(ctx context.Context, try func() bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if try() {
		return nil
	}
	ticker := time.NewTicker(guardedVelocityPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if try() {
				return nil
			}
		}
	}
}

func (q *guardedVelocityQueue) writeMetrics(out io.Writer) {
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_singles_total Guarded velocity requests dequeued without a cohort.\n# TYPE dwe_world_guarded_velocity_singles_total counter\ndwe_world_guarded_velocity_singles_total %d\n", q.singles.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_queue_full_total Guarded velocity requests rejected by the full queue.\n# TYPE dwe_world_guarded_velocity_queue_full_total counter\ndwe_world_guarded_velocity_queue_full_total %d\n", q.full.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_cohorts_total Total attempted multi-entity guarded velocity writes.\n# TYPE dwe_world_guarded_velocity_cohorts_total counter\ndwe_world_guarded_velocity_cohorts_total %d\n", q.attempts.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_cohort_items_total Requests in attempted guarded velocity cohorts.\n# TYPE dwe_world_guarded_velocity_cohort_items_total counter\ndwe_world_guarded_velocity_cohort_items_total %d\n", q.items.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_cohort_fallbacks_total Cohorts retried individually after a known no-write failure.\n# TYPE dwe_world_guarded_velocity_cohort_fallbacks_total counter\ndwe_world_guarded_velocity_cohort_fallbacks_total %d\n", q.fallback.Load())
}
