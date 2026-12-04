package meshnode

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	tickVelocityBacklog  = 64
	tickVelocityLimit    = mesh.DefaultTickVelocityLimit
	maxTickVelocityLimit = mesh.ExtendedWideTickVelocityLimit
	maxTickVelocityClaim = mesh.CohortTickVelocityLimit
)

type tickVelocityPhase uint8

const (
	tickVelocityWaiting tickVelocityPhase = iota
	tickVelocityDispatched
	tickVelocityReleased
	tickVelocityFinished
)

type tickVelocityRequest struct {
	ctx   context.Context
	input authority.MotionVelocityInput
	done  chan tickVelocityReply
	phase tickVelocityPhase              // protected by the queue mutex
	plan  *authority.GuardedVelocityPlan // accessed only by the claiming Tick
	ageAt time.Time                      // enqueue or claim time, protected by the queue mutex
}

func (r *tickVelocityRequest) motionInput() authority.MotionVelocityInput {
	input := r.input
	input.Plan = r.plan
	return input
}

type tickVelocityReply struct {
	owner    mesh.Authority
	fallback bool
	err      error
}

type tickVelocityCommit struct {
	request      *tickVelocityRequest
	owner        mesh.Authority
	recordIndex  int // set only by an acknowledged cold batch
	stateVersion foundation.Version
	revision     int64
}

func confirmedTickVelocity(request *tickVelocityRequest, record authority.Record, index int, stepped bool) tickVelocityCommit {
	version := record.State.Version
	if stepped {
		// Warm input and one Move share a revision. The receipt is sealed
		// before that Move. Cold inputs only commit the velocity change.
		version--
	}
	return tickVelocityCommit{request: request, owner: record.Authority, recordIndex: index,
		stateVersion: version, revision: record.Revision}
}

// The Tick claims a bounded ordered slice of requests. An active request
// retains its target until the Tick publishes or its scalar handler returns.
type tickVelocityQueue struct {
	limit          int
	mu             sync.Mutex
	pending        []*tickVelocityRequest
	active         map[foundation.EntityID]*tickVelocityRequest
	stopped        chan struct{}
	closed         bool
	queued         atomic.Uint64
	applied        atomic.Uint64
	fallback       atomic.Uint64
	waitFallback   atomic.Uint64
	unknown        atomic.Uint64
	coldAttempts   atomic.Uint64
	coldInputs     atomic.Uint64
	cohortTicks    atomic.Uint64
	fusedAttempted atomic.Uint64
	fusedCommitted atomic.Uint64
	fusedFallback  atomic.Uint64
	fusedUnknown   atomic.Uint64
	age            tickVelocityAgeMetrics
}

func newTickVelocityQueue(limit int) *tickVelocityQueue {
	return &tickVelocityQueue{
		limit:   limit,
		pending: make([]*tickVelocityRequest, 0, tickVelocityBacklog),
		active:  make(map[foundation.EntityID]*tickVelocityRequest),
		stopped: make(chan struct{}),
	}
}

func (n *Node) submitTickVelocity(ctx context.Context, request mesh.GuardedVelocityRequest,
	key authority.CommandKey,
) (mesh.Authority, error) {
	command := request.Command
	q := n.tickVelocity
	if q == nil || command.Kind != entity.SetVelocity || command.Validate() != nil ||
		request.Condition.Validate() != nil {
		return n.commandVelocityLocal(ctx, command, key, nil, &request.Condition)
	}
	// A stop or a stale projection hint cannot bypass an earlier guarded
	// velocity admission on this Worker when cold batching is enabled.
	if !n.config.StickyMotionColdVelocityBatch && (command.Vector == (foundation.Vec2{}) || !n.hasLocalReplica(command.Target)) {
		return n.commandVelocityLocal(ctx, command, key, nil, &request.Condition)
	}
	input := authority.MotionVelocityInput{Command: command, Key: key, Condition: request.Condition}
	var fallbackAt time.Time
	if wait := n.config.StickyMotionTickVelocityMaxWait; wait > 0 {
		fallbackAt = time.Now().Add(wait)
	}
	entry, err := q.enqueue(ctx, input)
	if err != nil {
		return mesh.Authority{}, err
	}
	reply := q.wait(entry, fallbackAt)
	if !reply.fallback {
		return reply.owner, reply.err
	}
	defer q.finishFallback(entry)
	if err := ctx.Err(); err != nil {
		return mesh.Authority{}, err
	}
	select {
	case <-q.stopped:
		return mesh.Authority{}, authoritykv.ErrUnavailable
	default:
	}
	return n.commandVelocityLocal(ctx, command, key, nil, &request.Condition)
}

func (q *tickVelocityQueue) enqueue(ctx context.Context, input authority.MotionVelocityInput) (*tickVelocityRequest, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		q.age.rejectedCanceled.Add(1)
		return nil, err
	}
	if q.closed {
		q.age.rejectedClosed.Add(1)
		return nil, authoritykv.ErrUnavailable
	}
	if len(q.pending)+len(q.active) >= tickVelocityBacklog {
		q.age.rejectedFull.Add(1)
		return nil, authoritykv.ErrUnavailable
	}
	input.Command.Component.Data = bytes.Clone(input.Command.Component.Data)
	request := &tickVelocityRequest{ctx: ctx, input: input, done: make(chan tickVelocityReply, 1), ageAt: time.Now()}
	q.pending = append(q.pending, request)
	q.queued.Add(1)
	return request, nil
}

func (q *tickVelocityQueue) wait(request *tickVelocityRequest, fallbackAt time.Time) tickVelocityReply {
	var expiry <-chan time.Time
	if !fallbackAt.IsZero() {
		timer := time.NewTimer(time.Until(fallbackAt))
		defer timer.Stop()
		expiry = timer.C
	}
	for {
		select {
		case reply := <-request.done:
			return reply
		case <-request.ctx.Done():
			return q.cancelWait(request, request.ctx.Err())
		case <-q.stopped:
			return q.cancelWait(request, authoritykv.ErrUnavailable)
		case <-expiry:
			expiry = nil
			if q.claimExpired(request) {
				return tickVelocityReply{fallback: true}
			}
		}
	}
}

func (q *tickVelocityQueue) cancelWait(request *tickVelocityRequest, err error) tickVelocityReply {
	q.mu.Lock()
	defer q.mu.Unlock()
	// Prefer a completed transaction if its reply raced with cancellation.
	select {
	case reply := <-request.done:
		return reply
	default:
	}
	switch request.phase {
	case tickVelocityWaiting:
		i := slices.Index(q.pending, request)
		if i >= 0 {
			q.pending = slices.Delete(q.pending, i, i+1)
		}
		request.observeResultAge(&q.age.enqueueToAbandon)
		request.phase = tickVelocityFinished
	case tickVelocityDispatched:
		request.observeResultAge(&q.age.claimToError)
		err = errors.Join(authoritykv.ErrResultUnknown, err)
	case tickVelocityReleased:
		request.observeResultAge(&q.age.claimToError)
		q.release(request)
	}
	return tickVelocityReply{err: err}
}

// claimExpired transfers only the oldest waiting request for a target. A
// concurrent Tick claim or scalar fallback retains the target reservation.
func (q *tickVelocityQueue) claimExpired(request *tickVelocityRequest) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || request.phase != tickVelocityWaiting || request.ctx.Err() != nil {
		return false
	}
	id := request.input.Command.Target
	if q.active[id] != nil {
		return false
	}
	for index, queued := range q.pending {
		if queued.input.Command.Target != id {
			continue
		}
		if queued != request {
			return false
		}
		q.pending = slices.Delete(q.pending, index, index+1)
		q.active[id] = request
		request.observeClaimAge(&q.age.enqueueToClaim, time.Now())
		request.phase = tickVelocityReleased
		q.fallback.Add(1)
		q.waitFallback.Add(1)
		return true
	}
	return false
}

// claim uses the complete, sorted motion inventory. Ineligible or temporarily
// unowned entities resume through the existing scalar path.
func (q *tickVelocityQueue) claim(candidates []authority.Record, accepts func(authority.Record) bool) (dispatched, fallback []*tickVelocityRequest) {
	dispatched, _, fallback = q.claimForTick(candidates, accepts, nil)
	return dispatched, fallback
}

func (q *tickVelocityQueue) claimForTick(candidates []authority.Record, accepts, acceptsCold func(authority.Record) bool) (moving, cold, fallback []*tickVelocityRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	remaining := q.pending[:0]
	var pageClaims map[uint64]int
	if q.limit > maxTickVelocityLimit {
		pageClaims = make(map[uint64]int)
	}
	var claimAt time.Time
	if len(q.pending) != 0 {
		claimAt = time.Now()
	}
	for _, request := range q.pending {
		if err := request.ctx.Err(); err != nil {
			request.observeResultAge(&q.age.enqueueToAbandon)
			request.phase = tickVelocityFinished
			request.done <- tickVelocityReply{err: err}
			continue
		}
		id := request.input.Command.Target
		if q.active[id] != nil || len(moving)+len(cold)+len(fallback) >= q.limit {
			remaining = append(remaining, request)
			continue
		}
		if pageClaims != nil {
			page := authority.WideMotionPageGroup(id)
			if pageClaims[page] == maxTickVelocityLimit {
				remaining = append(remaining, request)
				continue
			}
			pageClaims[page]++
		}
		q.active[id] = request
		request.observeClaimAge(&q.age.enqueueToClaim, claimAt)
		if index, found := findTickVelocityCandidate(candidates, id); found && request.input.Command.Vector != (foundation.Vec2{}) {
			candidate := candidates[index]
			if accepts == nil || accepts(candidate) {
				request.phase = tickVelocityDispatched
				moving = append(moving, request)
				continue
			}
			if acceptsCold != nil && acceptsCold(candidate) {
				request.phase = tickVelocityDispatched
				cold = append(cold, request)
				continue
			}
		}
		request.phase = tickVelocityReleased
		fallback = append(fallback, request)
	}
	clear(q.pending[len(remaining):])
	q.pending = remaining
	return moving, cold, fallback
}

func findTickVelocityCandidate(records []authority.Record, id foundation.EntityID) (int, bool) {
	return slices.BinarySearchFunc(records, id, func(record authority.Record, id foundation.EntityID) int {
		return cmp.Compare(record.Authority.Entity, id)
	})
}

// resumeFallback runs after the motion write lock has been released. A
// dispatched request reaches this path only after a confirmed no-write.
func (q *tickVelocityQueue) resumeFallback(requests []*tickVelocityRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, request := range requests {
		if request.phase == tickVelocityFinished {
			continue
		}
		if err := request.ctx.Err(); err != nil {
			request.observeResultAge(&q.age.claimToError)
			q.release(request)
			request.done <- tickVelocityReply{err: err}
		} else if q.closed {
			request.observeResultAge(&q.age.claimToError)
			q.release(request)
			request.done <- tickVelocityReply{err: authoritykv.ErrUnavailable}
		} else {
			request.phase = tickVelocityReleased
			q.fallback.Add(1)
			request.done <- tickVelocityReply{fallback: true}
		}
	}
}

func (q *tickVelocityQueue) release(request *tickVelocityRequest) {
	delete(q.active, request.input.Command.Target)
	request.phase = tickVelocityFinished
}

func (q *tickVelocityQueue) finishFallback(request *tickVelocityRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	request.observeResultAge(&q.age.claimToScalarExit)
	q.release(request)
}

func (q *tickVelocityQueue) complete(request *tickVelocityRequest, owner mesh.Authority, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err == nil {
		request.observeResultAge(&q.age.claimToPublished)
	} else {
		request.observeResultAge(&q.age.claimToError)
	}
	switch {
	case err == nil:
		q.applied.Add(1)
	case errors.Is(err, authoritykv.ErrResultUnknown):
		q.unknown.Add(1)
	}
	q.release(request)
	request.done <- tickVelocityReply{owner: owner, err: err}
}

func (q *tickVelocityQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	for _, request := range q.pending {
		request.observeResultAge(&q.age.enqueueToAbandon)
		request.phase = tickVelocityFinished
		request.done <- tickVelocityReply{err: authoritykv.ErrUnavailable}
	}
	clear(q.pending)
	q.pending = q.pending[:0]
	close(q.stopped)
}

func (q *tickVelocityQueue) writeMetrics(out io.Writer) {
	fmt.Fprintf(out, "# HELP dwe_world_motion_tick_velocity_limit Maximum guarded requests admitted from the shared queue per Tick.\n# TYPE dwe_world_motion_tick_velocity_limit gauge\ndwe_world_motion_tick_velocity_limit %d\n", q.limit)
	if q.limit > maxTickVelocityLimit {
		fmt.Fprintf(out, "# HELP dwe_world_motion_tick_velocity_cohort_ticks_total Published Ticks acknowledging more than the original 28 inputs.\n# TYPE dwe_world_motion_tick_velocity_cohort_ticks_total counter\ndwe_world_motion_tick_velocity_cohort_ticks_total %d\n", q.cohortTicks.Load())
	}
	fmt.Fprintf(out, "# HELP dwe_world_motion_tick_velocity_wait_fallback_total Guarded velocity requests that took the scalar path at their queue deadline.\n# TYPE dwe_world_motion_tick_velocity_wait_fallback_total counter\ndwe_world_motion_tick_velocity_wait_fallback_total %d\n",
		q.waitFallback.Load())
	const name = "dwe_world_motion_tick_velocity_total"
	fmt.Fprintf(out, "# HELP %s Outcomes of guarded velocity requests queued for a motion Tick.\n# TYPE %s counter\n", name, name)
	for _, series := range []struct {
		name  string
		value uint64
	}{
		{"queued", q.queued.Load()}, {"committed", q.applied.Load()},
		{"fallback", q.fallback.Load()}, {"unknown", q.unknown.Load()},
	} {
		fmt.Fprintf(out, "%s{outcome=%q} %d\n", name, series.name, series.value)
	}
	q.age.writeMetrics(out)
}

func (q *tickVelocityQueue) writeColdMetrics(out io.Writer) {
	fmt.Fprintf(out, "# HELP dwe_world_motion_cold_velocity_attempts_total Cohorts checked for stationary guarded velocity.\n# TYPE dwe_world_motion_cold_velocity_attempts_total counter\ndwe_world_motion_cold_velocity_attempts_total %d\n", q.coldAttempts.Load())
	fmt.Fprintf(out, "# HELP dwe_world_motion_cold_velocity_inputs_total Stationary guarded velocities confirmed in a cold cohort CAS.\n# TYPE dwe_world_motion_cold_velocity_inputs_total counter\ndwe_world_motion_cold_velocity_inputs_total %d\n", q.coldInputs.Load())
}

func (n *Node) completeTickVelocities(commits []tickVelocityCommit, err error) {
	if err != nil {
		err = errors.Join(authoritykv.ErrResultUnknown, err)
	}
	events := n.lifecycleJournal()
	for _, commit := range commits {
		if events != nil {
			n.recordTickVelocityCommit(events, commit)
		}
		n.tickVelocity.complete(commit.request, commit.owner, err)
	}
	if err == nil && len(commits) > maxTickVelocityLimit {
		n.tickVelocity.cohortTicks.Add(1)
	}
}

func (n *Node) commitTickVelocities(ctx context.Context, writer *authority.MotionWriter, candidates []authority.Record,
	claimed []*tickVelocityRequest, now time.Time,
) ([]authority.Record, []tickVelocityCommit, error) {
	var inputBuffer [maxTickVelocityLimit]authority.MotionVelocityInput
	inputs := inputBuffer[:len(claimed)]
	for i, request := range claimed {
		inputs[i] = request.motionInput()
		request.plan = nil
	}
	var remember func(foundation.EntityID, authority.MotionVelocityProof)
	if n.config.DurableMotionAckVelocity {
		remember = n.velocityProofs.remember
	}

	n.load.motionBatches.guardAttempted.Add(1)
	updated, applied, err := writer.TryCommitPageGuardedInputs(ctx, candidates, inputs, now, n.cadence().TickInterval, remember)
	var commits []tickVelocityCommit
	if err == nil && applied {
		commits = make([]tickVelocityCommit, 0, len(claimed))
		for _, request := range claimed {
			id := request.input.Command.Target
			i, found := findTickVelocityCandidate(updated, id)
			if !found || len(updated) != len(candidates) {
				err = authoritykv.ErrResultUnknown
				break
			}
			commits = append(commits, confirmedTickVelocity(request, updated[i], 0, true))
		}
	}
	if err != nil {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			n.load.motionBatches.unknown.Add(1)
		}
		for _, request := range claimed {
			n.tickVelocity.complete(request, mesh.Authority{}, err)
		}
		return nil, nil, err
	}
	if !applied {
		n.load.motionBatches.guardFallback.Add(1)
		return nil, nil, nil
	}
	n.load.motionBatches.guardApplied.Add(1)
	return updated, commits, nil
}
