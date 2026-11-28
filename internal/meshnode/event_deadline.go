package meshnode

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/telemetry"
)

const (
	eventInventoryInterval      = time.Second
	eventInventoryTimeout       = 20 * time.Second
	eventInventoryRecoveryLimit = 128
)

// deadlineTickSample contains ordered candidate records and selected jobs for
// one cutoff. It carries topology evidence, never a complete inventory.
type deadlineTickSample struct {
	records          []authority.Record
	jobs             []int
	reservedRows     int
	cutoff           time.Time
	jobStarted       time.Time
	topologyRevision int64
}

func (n *Node) durableDeadlineTick(ctx context.Context, pass tickPass) error {
	sample, err := n.sampleDeadlineTick(ctx, pass, nil)
	if err != nil {
		return err
	}
	return n.completeDeadlineTick(ctx, pass, sample)
}

func (n *Node) sampleDeadlineTick(ctx context.Context, pass tickPass, reserved map[foundation.EntityID]struct{}) (deadlineTickSample, error) {
	cutoff := time.Now()
	sampleCtx, endSample := telemetry.StartWorkerSpan(ctx, "world.tick.sample")
	n.load.deadlineIndex.attempt.Add(1)
	var candidates authority.EventCandidates
	var err error
	if len(reserved) == 0 {
		candidates, err = n.workIndex.ListEventCandidates(sampleCtx, n.identity(), cutoff)
	} else {
		candidates, err = n.workIndex.ListUnreservedEventCandidates(sampleCtx, n.identity(), cutoff, reserved)
	}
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
		return deadlineTickSample{}, err
	}
	n.load.deadlineIndex.observe(candidates, cutoff)
	sample := deadlineTickSample{
		records: candidates.Records, reservedRows: candidates.ReservedRows, cutoff: cutoff,
		jobStarted: time.Now(), topologyRevision: top.revision,
	}
	for i, record := range sample.records {
		if record.Deleted {
			continue
		}
		if record.Authority.Node != n.member.Node {
			if n.canResumeIncoming(record) {
				sample.jobs = append(sample.jobs, i)
			}
			continue
		}
		if !n.owns(record) || (record.Migration != nil && unfinished(record.Migration.Stage)) ||
			(pass&tickEvents != 0 && record.HasDueTimer(cutoff)) {
			sample.jobs = append(sample.jobs, i)
		}
	}
	return sample, nil
}

func (n *Node) completeDeadlineTick(ctx context.Context, pass tickPass, sample deadlineTickSample) error {
	jobCtx, endJobs := telemetry.StartWorkerSpan(ctx, "world.tick.entity_jobs")
	// Do not enter motion-related handoff grouping for an event-only world.
	witness, jobErr := n.runTickJobs(jobCtx, sample.records, sample.jobs, sample.cutoff, pass&tickEvents)
	endJobs(jobErr)
	n.observePassStage(pass, tickStageEntityJobs, sample.jobStarted, jobErr)

	publishStart := time.Now()
	publishCtx, endPublish := telemetry.StartWorkerSpan(ctx, "world.tick.publish")
	var publishErr error
	if len(sample.records) != 0 {
		publishErr = n.checkTickProjectionTopology(publishCtx, sample.topologyRevision, witness)
		if publishErr == nil {
			publishErr = n.install(sample.records...)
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
