package meshnode

import (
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

const guardedVelocityBacklog = 64

type guardedVelocityQueue struct {
	incoming chan guardedVelocityRequest
	done     chan struct{}
	attempts atomic.Uint64
	items    atomic.Uint64
	fallback atomic.Uint64
	singles  atomic.Uint64
	full     atomic.Uint64
}

type guardedVelocityRequest struct {
	ctx  context.Context
	op   authority.GuardedVelocityBatchOperation
	done chan guardedVelocityReply
}

type guardedVelocityReply struct {
	owner mesh.Authority
	err   error
}

func newGuardedVelocityQueue() *guardedVelocityQueue {
	return &guardedVelocityQueue{
		incoming: make(chan guardedVelocityRequest, guardedVelocityBacklog),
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
	request := guardedVelocityRequest{
		ctx: ctx, op: authority.GuardedVelocityBatchOperation{Command: command, Key: key, Condition: condition},
		done: make(chan guardedVelocityReply, 1),
	}
	select {
	case q.incoming <- request:
	default:
		q.full.Add(1)
		return mesh.Authority{}, authoritykv.ErrUnavailable
	}
	select {
	case reply := <-request.done:
		return reply.owner, reply.err
	case <-ctx.Done():
		return mesh.Authority{}, ctx.Err()
	case <-q.done:
		// The runtime may have committed before it stopped. Keep the
		// original operation ID authoritative for any later retry.
		return mesh.Authority{}, authoritykv.ErrResultUnknown
	}
}

func (n *Node) runGuardedVelocity(ctx context.Context) {
	q := n.guardedVelocity
	defer close(q.done)
	var pending guardedVelocityRequest
	for ctx.Err() == nil {
		first := pending
		pending = guardedVelocityRequest{}
		if first.done == nil {
			select {
			case <-ctx.Done():
				return
			case first = <-q.incoming:
			}
		}
		if first.ctx.Err() != nil {
			continue
		}
		var requests [authority.MaxGuardedVelocityBatch]guardedVelocityRequest
		requests[0] = first
		batch := requests[:1]
	drain:
		for range authority.MaxGuardedVelocityBatch - 1 {
			select {
			case next := <-q.incoming:
				if next.ctx.Err() != nil {
					continue
				}
				if slices.ContainsFunc(batch, func(r guardedVelocityRequest) bool { return r.op.Command.Target == next.op.Command.Target }) {
					// Preserve order for the same entity without creating
					// a second pending queue.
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

func (n *Node) writeGuardedVelocityCohort(ctx context.Context, requests []guardedVelocityRequest) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if len(requests) == 1 {
		n.guardedVelocity.singles.Add(1)
		n.writeGuardedVelocitySingle(ctx, requests[0])
		return
	}
	var ids [authority.MaxGuardedVelocityBatch]foundation.EntityID
	var ops [authority.MaxGuardedVelocityBatch]authority.GuardedVelocityBatchOperation
	for i, request := range requests {
		ids[i], ops[i] = request.op.Command.Target, request.op
	}
	q := n.guardedVelocity
	q.attempts.Add(1)
	q.items.Add(uint64(len(requests)))
	unlock := n.holdHandoffStripes(ids[:len(requests)])
	n.motionMu.RLock()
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
	n.motionMu.RUnlock()
	unlock()
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) &&
		(errors.Is(err, authority.ErrGuardedVelocityBatchLimit) || errors.Is(err, authority.ErrConflict)) {
		q.fallback.Add(1)
		for _, request := range requests {
			n.writeGuardedVelocitySingle(ctx, request)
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

func (n *Node) writeGuardedVelocitySingle(ctx context.Context, request guardedVelocityRequest) {
	if err := request.ctx.Err(); err != nil {
		request.done <- guardedVelocityReply{err: err}
		return
	}
	op := request.op
	owner, err := n.commandVelocityLocal(ctx, op.Command, op.Key, nil, &op.Condition)
	request.done <- guardedVelocityReply{owner: owner, err: err}
}

func (q *guardedVelocityQueue) writeMetrics(out io.Writer) {
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_singles_total Guarded velocity requests dequeued without a cohort.\n# TYPE dwe_world_guarded_velocity_singles_total counter\ndwe_world_guarded_velocity_singles_total %d\n", q.singles.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_queue_full_total Guarded velocity requests rejected by the full queue.\n# TYPE dwe_world_guarded_velocity_queue_full_total counter\ndwe_world_guarded_velocity_queue_full_total %d\n", q.full.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_cohorts_total Total attempted multi-entity guarded velocity writes.\n# TYPE dwe_world_guarded_velocity_cohorts_total counter\ndwe_world_guarded_velocity_cohorts_total %d\n", q.attempts.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_cohort_items_total Requests in attempted guarded velocity cohorts.\n# TYPE dwe_world_guarded_velocity_cohort_items_total counter\ndwe_world_guarded_velocity_cohort_items_total %d\n", q.items.Load())
	fmt.Fprintf(out, "# HELP dwe_world_guarded_velocity_cohort_fallbacks_total Cohorts retried individually after a known no-write failure.\n# TYPE dwe_world_guarded_velocity_cohort_fallbacks_total counter\ndwe_world_guarded_velocity_cohort_fallbacks_total %d\n", q.fallback.Load())
}
