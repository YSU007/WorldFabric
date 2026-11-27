package meshnode

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
)

const (
	authorityWriteStripes         = 64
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
	n.motionMu.RLock()
	return func() {
		n.motionMu.RUnlock()
		lock.Unlock()
	}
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
func (n *Node) runTickJobs(ctx context.Context, records []authority.Record, jobs []int, now time.Time) error {
	if len(jobs) == 0 {
		return nil
	}
	if len(jobs) == 1 {
		i := jobs[0]
		next, err := n.runTickJob(ctx, records[i], now)
		records[i] = next
		return err
	}

	errs := make([]error, len(jobs))
	count := min(n.durableTickParallelism(), len(jobs))
	var workers sync.WaitGroup
	var next atomic.Int64
	workers.Add(count)
	for range count {
		go func() {
			defer workers.Done()
			for job := int(next.Add(1) - 1); job < len(jobs); job = int(next.Add(1) - 1) {
				i := jobs[job]
				records[i], errs[job] = n.runTickJob(ctx, records[i], now)
			}
		}()
	}
	workers.Wait()
	return errors.Join(errs...)
}

func (n *Node) runTickJob(ctx context.Context, captured authority.Record, now time.Time) (authority.Record, error) {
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
	// A row sampled as incoming may already have activated during this tick.
	// Publish it without taking an additional simulation step.
	if captured.Authority.Node != n.member.Node {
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
	return n.tickEntity(ctx, current, now)
}
