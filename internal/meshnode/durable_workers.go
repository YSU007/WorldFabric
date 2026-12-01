package meshnode

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
)

const (
	authorityWriteStripes         = 256
	defaultDurableTickParallelism = 4
)

// Ordinary mutations wait for an in-flight same-cell sample and batch commit.
// Commands that may move an entity, and slow tick jobs, can perform peer I/O
// while holding only their own entity stripe. Their store writes remain fenced.
func (n *Node) lockAuthorityWrite(id foundation.EntityID, protectMotion bool) func() {
	lock := &n.authorityWrites[uint64(id)%authorityWriteStripes]
	lock.Lock()
	if !protectMotion {
		return lock.Unlock
	}
	waitStart := time.Now()
	n.motionMu.RLock()
	n.load.motionLockWait[motionLockCommand].observe(time.Since(waitStart))
	return func() {
		n.unlockMotionReader()
		lock.Unlock()
	}
}

func (n *Node) unlockMotionReader() {
	if n.config.StickyMotionPrelockRead {
		// A reported failure can leave a write outcome unknown. Invalidate
		// on every protected exit before an exclusive sampler can proceed.
		n.motionGeneration.Add(1)
	}
	n.motionMu.RUnlock()
}

func (n *Node) canResumeIncoming(r authority.Record) bool {
	m := r.Migration
	return m != nil && m.Target == n.identity() &&
		(m.Stage == authority.TargetReady || m.Stage == authority.Committing || m.Stage == authority.Recovering)
}

func (n *Node) durableTickParallelism() int {
	if n.config.DurableTickParallelism == 0 {
		return defaultDurableTickParallelism
	}
	return n.config.DurableTickParallelism
}

// runTickJobs bounds the concurrent slow path. Each job owns exactly one
// input row and publishes after every job joins. Timer order is per entity.
func (n *Node) runTickJobs(ctx context.Context, records []authority.Record, jobs []int, now time.Time, pass tickPass) (int64, error) {
	countJobs := len(jobs)
	runSingle := func(i int) error {
		next, err := n.runTickJob(ctx, records[i], now, pass)
		records[i] = next
		return err
	}
	run := func(job int) (int64, error) { return 0, runSingle(jobs[job]) }
	if pass&tickMotion != 0 && n.config.DurableHandoffBatch && countJobs != 0 {
		tasks := n.groupTickHandoffs(records, jobs, now)
		countJobs = len(tasks)
		run = func(job int) (int64, error) {
			task := tasks[job]
			if task.cell != "" {
				return n.runTickHandoffBatch(ctx, records, task, now, pass)
			}
			return 0, runSingle(task.indices[0])
		}
	}
	if countJobs == 0 {
		return 0, nil
	}
	if countJobs == 1 {
		return run(0)
	}
	type outcome struct {
		topologyRevision int64
		err              error
	}
	outcomes := make([]outcome, countJobs)
	count := min(n.durableTickParallelism(), countJobs)
	if count > 1 && pass&tickEvents != 0 && n.config.SimulationMode == simulation.EventDriven && n.config.DurableEventTimerReadyBatch {
		ctx = context.WithValue(ctx, dueReadyTickKey{}, &dueReadyCohorts{
			width: min(count, authority.MaxHandoffBatch), window: dueReadyBatchWindow,
		})
	}
	var workers sync.WaitGroup
	var next atomic.Int64
	workers.Add(count)
	for range count {
		go func() {
			defer workers.Done()
			for job := int(next.Add(1) - 1); job < countJobs; job = int(next.Add(1) - 1) {
				outcomes[job].topologyRevision, outcomes[job].err = run(job)
			}
		}()
	}
	workers.Wait()
	// Each nonzero witness followed every mutation of its own task. If
	// all tasks witnessed the same topology, the last linearizable read
	// followed every task's last mutation and saw that topology.
	revision := outcomes[0].topologyRevision
	var failures []error
	for _, outcome := range outcomes {
		if outcome.topologyRevision != revision {
			revision = 0
		}
		if outcome.err != nil {
			failures = append(failures, outcome.err)
		}
	}
	return revision, errors.Join(failures...)
}

func (n *Node) runTickJob(ctx context.Context, captured authority.Record, now time.Time, pass tickPass) (authority.Record, error) {
	id := captured.Authority.Entity
	unlock := n.lockAuthorityWrite(id, false)
	defer unlock()

	// RPCs can have completed between the tick sample and the stripe lock.
	current, err := n.store.Get(ctx, id)
	if err != nil {
		return captured, err
	}
	if current.Deleted {
		return current, nil
	}
	if current.Authority.Node != n.member.Node {
		if n.canResumeIncoming(current) {
			return n.driveMigration(ctx, current)
		}
		return current, nil
	}
	// A row may have activated or returned to this node after sampling.
	// Publish the current authority without reusing the earlier tick.
	if captured.Authority.Node != n.member.Node || captured.Authority.Epoch != current.Authority.Epoch {
		return current, nil
	}
	if !n.owns(current) {
		recovered, err := n.store.Recover(ctx, n.identity(), id)
		if err != nil {
			return current, err
		}
		current = recovered
	}
	if m := current.Migration; m != nil && unfinished(m.Stage) {
		return n.driveMigration(ctx, current)
	}
	return n.tickEntity(ctx, current, now, pass)
}
