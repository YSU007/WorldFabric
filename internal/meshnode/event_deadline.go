package meshnode

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/telemetry"
)

const (
	eventInventoryInterval      = time.Second
	eventInventoryTimeout       = 20 * time.Second
	eventInventoryRecoveryLimit = 128
)

// durableDeadlineTick runs only timely candidates and unfinished handoffs.
// Its result is a set of independent updates, never a complete projection.
func (n *Node) durableDeadlineTick(ctx context.Context, pass tickPass) error {
	cutoff := time.Now()
	sampleCtx, endSample := telemetry.StartWorkerSpan(ctx, "world.tick.sample")
	n.load.deadlineIndex.attempt.Add(1)
	candidates, err := n.workIndex.ListEventCandidates(sampleCtx, n.identity(), cutoff)
	var top *meshTopology
	if err == nil {
		if candidates.Topology == nil {
			err = authority.ErrWorkIndexSchema
		} else {
			top, _, err = n.sampledTopology(sampleCtx, nil, candidates.Revision, true, false, candidates.Topology)
		}
	}
	endSample(err)
	n.observePassStage(pass, tickStageSample, cutoff, err)
	if err != nil {
		return err
	}
	n.load.deadlineIndex.observe(candidates, cutoff)

	jobStart := time.Now()
	jobCtx, endJobs := telemetry.StartWorkerSpan(ctx, "world.tick.entity_jobs")
	records := candidates.Records
	jobs := make([]int, 0, len(records))
	for i, record := range records {
		if record.Deleted {
			continue
		}
		if record.Authority.Node != n.member.Node {
			if n.canResumeIncoming(record) {
				jobs = append(jobs, i)
			}
			continue
		}
		if !n.owns(record) || (record.Migration != nil && unfinished(record.Migration.Stage)) ||
			(pass&tickEvents != 0 && record.HasDueTimer(cutoff)) {
			jobs = append(jobs, i)
		}
	}
	// Do not enter motion-related handoff grouping for an event-only world.
	witness, jobErr := n.runTickJobs(jobCtx, records, jobs, cutoff, pass&tickEvents)
	endJobs(jobErr)
	n.observePassStage(pass, tickStageEntityJobs, jobStart, jobErr)

	publishStart := time.Now()
	publishCtx, endPublish := telemetry.StartWorkerSpan(ctx, "world.tick.publish")
	var publishErr error
	if len(records) != 0 {
		publishErr = n.checkTickProjectionTopology(publishCtx, top.revision, witness)
		if publishErr == nil {
			publishErr = n.install(records...)
		}
	}
	endPublish(publishErr)
	n.observePassStage(pass, tickStagePublish, publishStart, publishErr)
	return errors.Join(jobErr, publishErr)
}

// runEventInventory refreshes complete membership and recovers old-incarnation
// rows that have neither a deadline nor a migration. A single goroutine owns
// the refresh cadence. It can wait for a slow scan without delaying sparse
// ticks, and both lanes serialize writes to one entity through the same stripe.
func (n *Node) runEventInventory(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var warned time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		refresh, cancel := context.WithTimeout(ctx, eventInventoryTimeout)
		err := n.refreshEventInventory(refresh)
		cancel()
		if err != nil && ctx.Err() == nil && !errors.Is(err, ErrInactiveCell) && !errors.Is(err, errFrozenCell) &&
			time.Since(warned) >= time.Second {
			slog.Warn("event inventory refresh deferred", "node", n.member.Node, "error", err)
			warned = time.Now()
		}
		timer.Reset(eventInventoryInterval)
	}
}

func (n *Node) refreshEventInventory(ctx context.Context) error {
	n.load.deadlineIndex.projectionAttempt.Add(1)
	work, proof, stats, err := n.workIndex.ListForMarkerDeltaEventTick(ctx, n.identity())
	var top *meshTopology
	topologyAttempted := err == nil
	if topologyAttempted {
		if proof == nil {
			err = authority.ErrWorkIndexSchema
		} else {
			top, _, err = n.sampledTopology(ctx, nil, work.Revision, true, false, proof)
		}
	}
	if stats.MarkerAttempted {
		n.load.workTickSample.observe(stats, topologyAttempted, proof != nil)
	}
	if err != nil {
		if errors.Is(err, ErrInactiveCell) || errors.Is(err, errFrozenCell) {
			n.loaded.Store(false)
		}
		return err
	}

	var recoveries []int
	var remaining bool
	for i, record := range work.Records {
		if !record.Deleted && record.Authority.Node == n.member.Node && !n.owns(record) {
			if len(recoveries) == eventInventoryRecoveryLimit {
				remaining = true
				break
			}
			recoveries = append(recoveries, i)
		}
	}
	// Recover retains the original deadline and aborts an interrupted
	// migration when the old writer's incarnation was replaced. A pass
	// without simulation flags cannot settle timers from this full scan.
	_, recoverErr := n.runTickJobs(ctx, work.Records, recoveries, time.Time{}, 0)
	if recoverErr != nil || remaining {
		n.loaded.Store(false)
	}
	if err := n.requireProjectionTopology(ctx, top.revision); err != nil {
		return errors.Join(recoverErr, err)
	}
	if err := n.installWork(work); err != nil {
		return errors.Join(recoverErr, err)
	}
	n.collectCosts(work.Records, top.revision)
	n.markProjectedTopology(top.revision)
	n.load.deadlineIndex.projectionSuccess.Add(1)
	if recoverErr == nil && !remaining {
		n.loaded.Store(true)
	}
	return recoverErr
}
