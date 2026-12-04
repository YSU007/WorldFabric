package meshnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrPersistentMode = errors.New("operation requires durable mesh authority")
	ErrTimerCapacity  = authority.ErrTimerCapacity
)

const durableCommandPrefix = authority.ClientOperationPrefix

func validOperationID(id string) bool {
	return len(id) > 0 && len(id) <= 96 && utf8.ValidString(id) && strings.TrimSpace(id) == id
}

func operationKey(prefix, id string, value any) (*authority.CommandKey, error) {
	if !validOperationID(id) {
		return nil, entity.ErrInvalid
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(encoded)
	return &authority.CommandKey{ID: prefix + id, Digest: hex.EncodeToString(hash[:])}, nil
}

func (n *Node) Command(ctx context.Context, request mesh.CommandRequest) (_ mesh.Authority, commandErr error) {
	if n.store == nil {
		return mesh.Authority{}, ErrPersistentMode
	}
	if err := request.Command.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	key, err := operationKey(durableCommandPrefix, request.ID, request.Command)
	if err != nil {
		return mesh.Authority{}, err
	}
	telemetry.BindHTTPEntity(ctx, uint64(request.Command.Target))
	if events := n.store.LifecycleEvents(); events != nil {
		n.recordCommandIngress(ctx, events, request.Command.Target, key.ID, runtimeevents.CommandAccepted, nil)
		defer func() {
			if commandErr != nil && !errors.Is(commandErr, authoritykv.ErrResultUnknown) {
				n.recordCommandIngress(ctx, events, request.Command.Target, key.ID, runtimeevents.CommandRejected, commandErr)
			}
		}()
	}
	if request.Command.Kind == entity.SetVelocity && n.hasLocalReplica(request.Command.Target) {
		current, err := n.commandVelocityLocal(ctx, request.Command, *key, nil, nil)
		if !errors.Is(err, authority.ErrStaleRoute) || errors.Is(err, authoritykv.ErrResultUnknown) {
			return current, err
		}
	}
	current, replayed, err := n.store.ResolveCommand(ctx, request.Command.Target, *key)
	if err != nil {
		return mesh.Authority{}, err
	}
	if replayed {
		n.recordCommandReplay(ctx, current, key.ID)
		return current.Authority, nil
	}
	if current.Deleted {
		return mesh.Authority{}, entity.ErrNotFound
	}
	if n.owns(current) {
		return n.commandLocal(ctx, current, request)
	}
	routed := mesh.RoutedCommandV2{Authority: current.Authority, Fencing: current.Fencing, Request: request}
	var result mesh.Authority
	n.load.noteCross(current.Authority.Cell)
	if err := mesh.Call(ctx, n.http, current.Authority.Endpoint, "/internal/v2/command", n.config.Secret, routed, &result); err != nil {
		return mesh.Authority{}, peerCommandError(err)
	}
	n.observePeerAck(mesh.Identity{Node: current.Authority.Node, Incarnation: current.Authority.Incarnation}, "command.forward")
	return result, nil
}

func (n *Node) commandLocal(ctx context.Context, expected authority.Record, request mesh.CommandRequest) (mesh.Authority, error) {
	key, err := operationKey(durableCommandPrefix, request.ID, request.Command)
	if err != nil {
		return mesh.Authority{}, err
	}
	if err := request.Command.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	if request.Command.Kind == entity.SetVelocity {
		current, err := n.commandVelocityLocal(ctx, request.Command, *key, &expected, nil)
		if errors.Is(err, authority.ErrStaleRoute) {
			return mesh.Authority{}, ErrStaleAuthority
		}
		return current, err
	}
	unlock := n.lockAuthorityWrite(request.Command.Target, !request.Command.Moves())
	defer unlock()
	for range 3 {
		current, replayed, err := n.store.ResolveCommand(ctx, request.Command.Target, *key)
		if err != nil {
			return mesh.Authority{}, err
		}
		if replayed {
			n.recordCommandReplay(ctx, current, key.ID)
			return current.Authority, nil
		}
		if !n.owns(current) || current.Authority.Epoch != expected.Authority.Epoch || current.Fencing != expected.Fencing ||
			current.Authority.Entity != expected.Authority.Entity || current.Deleted {
			return mesh.Authority{}, ErrStaleAuthority
		}
		next, err := n.applyDurable(ctx, current, request.Command, current.Timers, key)
		if errors.Is(err, authority.ErrConflict) && !errors.Is(err, authority.ErrOperationConflict) {
			continue
		}
		if err != nil {
			return mesh.Authority{}, err
		}
		return next.Authority, n.install(next)
	}
	return mesh.Authority{}, authority.ErrConflict
}

func (n *Node) commandVelocityLocal(ctx context.Context, command entity.Command, key authority.CommandKey,
	expected *authority.Record, condition *entity.PublicUintCondition,
) (mesh.Authority, error) {
	unlock := n.lockAuthorityWrite(command.Target, true)
	defer unlock()
	guarded := condition != nil && expected == nil
	if guarded {
		start := time.Now()
		defer func() { n.load.motionVelocity.lockHeld.observe(time.Since(start)) }()
	}
	if guarded && n.config.DurableMotionAckVelocity {
		proof, found := n.velocityProofs.take(command.Target, time.Now())
		if !found {
			n.load.motionVelocity.noProof.Add(1)
		} else {
			next, err := n.store.CommitGuardedVelocityFromMotionProof(ctx, n.identity(), n.member.Cell, key, command, *condition, proof)
			switch {
			case err == nil:
				n.load.motionVelocity.hit.Add(1)
				return next.Authority, n.install(next)
			case errors.Is(err, authoritykv.ErrResultUnknown):
				n.load.motionVelocity.unknown.Add(1)
				return mesh.Authority{}, err
			case errors.Is(err, authority.ErrMotionVelocityProof):
				n.load.motionVelocity.inapplicable.Add(1)
			case errors.Is(err, authority.ErrMotionVelocityCompare):
				n.load.motionVelocity.compareFallback.Add(1)
			default:
				return mesh.Authority{}, err
			}
		}
	}
	var next authority.Record
	var replayed bool
	var err error
	switch {
	case condition != nil:
		next, replayed, err = n.store.CommitGuardedLocalVelocity(ctx, n.identity(), n.member.Cell, key, command, *condition)
	case expected != nil:
		next, replayed, err = n.store.CommitVelocity(ctx, n.identity(), *expected, key, command)
	default:
		next, replayed, err = n.store.CommitLocalVelocity(ctx, n.identity(), n.member.Cell, key, command)
	}
	if err != nil {
		return mesh.Authority{}, err
	}
	if replayed {
		return next.Authority, nil
	}
	return next.Authority, n.install(next)
}

func (n *Node) applyDurable(ctx context.Context, current authority.Record, command entity.Command,
	timers []authority.Timer, key *authority.CommandKey,
) (authority.Record, error) {
	return n.applyDurableAt(ctx, current, command, timers, key, time.Time{})
}

func (n *Node) applyDurableAt(ctx context.Context, current authority.Record, command entity.Command,
	timers []authority.Timer, key *authority.CommandKey, dueCutoff time.Time,
) (authority.Record, error) {
	record, err := entity.Restore(current.State)
	if err != nil {
		return authority.Record{}, err
	}
	if err := record.CheckVersion(command); err != nil {
		return authority.Record{}, err
	}
	change := authority.Update{State: current.State, Timers: timers, Key: key}
	if key != nil {
		change.Effect = &command
	}
	if command.Kind == entity.Despawn {
		change.Deleted, change.Timers = true, nil
		return n.store.Commit(ctx, n.identity(), current, change)
	}
	if err := record.Apply(command); err != nil {
		return authority.Record{}, err
	}
	change.State = record.Snapshot()
	if command.Moves() {
		var top *meshTopology
		if n.config.DurableEventTimerTopologyHint && !dueCutoff.IsZero() && key != nil {
			hint, cell := n.dueTimerRouteHint(current, command.Vector)
			if hint != nil {
				stats := &n.load.timerTopologyHint
				stats.attempted.Add(1)
				start := time.Now()
				result, moveErr := n.moveAuthority(ctx, hint, current, cell, change, dueCutoff, true)
				missingTarget := errors.Is(moveErr, errTimerRouteTargetMissing)
				staleTopology := errors.Is(moveErr, authority.ErrDueTimerTopologyStale)
				if (!missingTarget && !staleTopology) || errors.Is(moveErr, authoritykv.ErrResultUnknown) {
					stats.avoidedReads.Add(1)
					if moveErr == nil {
						stats.confirmed.Add(1)
					}
					n.recordDurableHandoff(start, moveErr)
					return result, moveErr
				}
				stats.fallbacks.Add(1)
				var readErr error
				top, readErr = n.currentTopology(ctx)
				if readErr != nil || (missingTarget && top.revision == hint.revision) {
					err := errors.Join(moveErr, readErr)
					n.recordDurableHandoff(start, err)
					return authority.Record{}, err
				}
			}
		}
		if top == nil {
			var err error
			top, err = n.currentTopology(ctx)
			if err != nil {
				return authority.Record{}, err
			}
		}
		if top.value.StickyOwnership {
			if !top.value.Bounds.Owns(command.Vector) {
				return authority.Record{}, world.ErrOutOfWorld
			}
			return n.store.Commit(ctx, n.identity(), current, change)
		}
		cell, found := top.partition.Locate(command.Vector)
		if !found {
			return authority.Record{}, world.ErrOutOfWorld
		}
		if cell != current.Authority.Cell {
			start := time.Now()
			result, err := n.moveAuthority(ctx, top, current, cell, change, dueCutoff, false)
			n.recordDurableHandoff(start, err)
			return result, err
		}
	}
	return n.store.Commit(ctx, n.identity(), current, change)
}

func (n *Node) recordDurableHandoff(start time.Time, err error) {
	n.load.handoffs.Add(1)
	n.load.handoffNanos.Add(int64(time.Since(start)))
	if err != nil {
		n.load.handoffFailures.Add(1)
	}
}

type tickPass uint8

const (
	tickMotion tickPass = 1 << iota
	tickEvents
	tickCombined = tickMotion | tickEvents
)

func (n *Node) observePassStage(pass tickPass, stage tickStage, started time.Time, err error) {
	// Extra polls must not contribute to fixed Tick phase metrics.
	if pass != tickEvents {
		n.load.observeTickStage(stage, started, err)
	}
}

type motionTick struct {
	records          []authority.Record
	work             authority.WorkSnapshot
	jobs             []int
	now              time.Time
	topologyRevision int64
	motionReadback   bool
	publicationRows  tickPublicationRows
	velocityCommits  []tickVelocityCommit
}

func (n *Node) durableTick(ctx context.Context, pass tickPass, scratch *authority.WorkTickScratch) error {
	var keepScratch bool
	if scratch != nil {
		defer func() {
			if !keepScratch {
				scratch.Reset()
			}
		}()
	}
	if n.config.EventDeadlineWorkIndex {
		return n.durableDeadlineTick(ctx, pass)
	}
	sample, failures := n.sampleAndMove(ctx, pass, scratch)
	if sample == nil {
		n.invalidateStampedProjection()
		return failures
	}
	jobStart := time.Now()
	jobCtx, endJobs := telemetry.StartWorkerSpan(ctx, "world.tick.entity_jobs")
	witnessedTopology, jobFailures := n.runTickJobs(jobCtx, sample.records, sample.jobs, sample.now, pass)
	endJobs(jobFailures)
	n.observePassStage(pass, tickStageEntityJobs, jobStart, jobFailures)
	publishStart := time.Now()
	publishCtx, endPublish := telemetry.StartWorkerSpan(ctx, "world.tick.publish")
	// Slow jobs and motion readbacks can load fresh canonical rows after
	// sampling. Revision-acknowledged motion results were built under the
	// transaction's topology fence.
	if len(sample.jobs) != 0 || sample.motionReadback {
		if err := n.checkTickProjectionTopology(publishCtx, sample.topologyRevision, witnessedTopology); err != nil {
			n.invalidateStampedProjection()
			endPublish(err)
			n.observePassStage(pass, tickStagePublish, publishStart, err)
			n.completeTickVelocities(sample.velocityCommits, err)
			return errors.Join(failures, jobFailures, err)
		}
	}
	var publishErr error
	rows := sample.publicationRows
	if jobFailures != nil {
		rows = tickPublicationRows{uncertain: true}
	}
	if n.workIndex != nil {
		publishErr = n.installAt(sample.work, rows)
	} else {
		publishErr = n.install(sample.records...)
	}
	if publishErr == nil {
		n.collectWorkCosts(sample.work, sample.topologyRevision, rows)
		n.markProjectedTopology(sample.topologyRevision)
		if n.config.DurableSetupSpawnBatch && sample.work.Revision > n.setupProjectedRevision.Load() {
			n.setupProjectedRevision.Store(sample.work.Revision)
		}
	}
	endPublish(publishErr)
	n.observePassStage(pass, tickStagePublish, publishStart, publishErr)
	n.completeTickVelocities(sample.velocityCommits, publishErr)
	err := errors.Join(failures, jobFailures, publishErr)
	if scratch != nil && err == nil && ctx.Err() == nil && !n.config.StickyMotionPrelockRead &&
		rows.classified && len(rows.dirty) == 0 && !sample.motionReadback && len(sample.jobs) == 0 {
		keepScratch = scratch.RetainPublishedColdRows(sample.work)
	}
	return err
}

func (n *Node) checkTickProjectionTopology(ctx context.Context, sampled, witnessed int64) error {
	if witnessed == 0 || sampled != witnessed {
		return n.requireProjectionTopology(ctx, sampled)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The witness covers the topology and canonical records in one read.
	// A concurrent request may have since observed a newer topology.
	live := n.topology.Load()
	if live.revision != witnessed {
		return ErrTopologyChanging
	}
	_, err := n.activeAssignment(live)
	return err
}

// Keep writes that only mutate the current cell off the read-to-CAS window.
// A slow job, including an oversized batch fallback, never executes here.
func (n *Node) sampleAndMove(ctx context.Context, pass tickPass, scratch *authority.WorkTickScratch) (*motionTick, error) {
	step := n.cadence().TickInterval
	sampleStart := time.Now()
	sampleCtx, endSample := telemetry.StartWorkerSpan(ctx, "world.tick.sample")
	integrate := pass&tickMotion != 0 && n.config.SimulationMode != simulation.EventDriven
	revisioned := n.workIndex != nil || n.store.SupportsTickListRevision()
	prelock := n.config.StickyMotionPrelockRead && integrate
	q := n.tickVelocity
	var claimedVelocities, coldVelocities, fallbackVelocities []*tickVelocityRequest
	velocityQueueSampled := false
	if q != nil && integrate {
		// Register before the motion unlock. Scalar fallbacks can take
		// the entity stripe and motion read lock only after this Tick.
		defer func() {
			if !velocityQueueSampled {
				_, fallbackVelocities = q.claim(nil, nil)
			}
			fallbackVelocities = append(fallbackVelocities, claimedVelocities...)
			q.resumeFallback(append(fallbackVelocities, coldVelocities...))
		}()
	}
	var inventory tickInventory
	var err error
	var generation uint64
	var readElapsed time.Duration
	sampled := prelock && n.cachedTickAdmission()
	if sampled {
		generation = n.motionGeneration.Load()
		started := time.Now()
		inventory, err = n.readTickInventory(sampleCtx, pass, integrate, scratch)
		readElapsed = time.Since(started)
		n.load.motionPrelock[prelockRead].observe(readElapsed)
		if err := sampleCtx.Err(); err != nil {
			endSample(err)
			n.observePassStage(pass, tickStageSample, sampleStart, err)
			return nil, err
		}
	}
	if pass != tickEvents {
		waitStart := sampleStart
		if sampled {
			waitStart = time.Now()
		}
		n.motionMu.Lock()
		defer n.motionMu.Unlock()
		locked := time.Now()
		n.load.motionLockWait[motionLockTick].observe(locked.Sub(waitStart))
		if prelock {
			defer func() { n.load.motionPrelock[prelockHold].observe(time.Since(locked)) }()
		}
	}
	if integrate && n.HasMotionLifecycle() {
		batches := n.load.motionBatches.acknowledged.Load()
		rows := n.load.motionBatches.rows.Load()
		defer n.recordTickMotion(ctx, batches, rows)
	}
	useVelocityProofs := n.config.DurableMotionAckVelocity && pass&tickMotion != 0
	keepVelocityProofs := false
	if useVelocityProofs {
		n.velocityProofs.clear()
		defer func() {
			if !keepVelocityProofs {
				n.velocityProofs.clear()
			}
		}()
	}
	var before *meshTopology
	// A cached inactive or frozen assignment only gives us a reason to
	// check admission before scanning. A current read can admit it again.
	if !revisioned || !n.cachedTickAdmission() {
		before, err = n.currentTopology(sampleCtx)
		if err == nil {
			_, err = n.activeAssignment(before)
		}
		if err != nil {
			endSample(err)
			n.observePassStage(pass, tickStageSample, sampleStart, err)
			return nil, err
		}
	}
	var now time.Time
	adopted := false
	if sampled && err == nil && inventory.topology != nil && before == nil && generation == n.motionGeneration.Load() {
		// Evaluate timer eligibility under the lock, even if the candidate's
		// inventory was captured much earlier. Projection-only ticks take
		// the exact locked path to validate current member and topology.
		now = time.Now()
		adopted = n.hasLocalMotion(inventory.work, now)
	}
	if adopted {
		n.load.motionPrelock[prelockAdopted].observe(readElapsed)
	} else {
		var fallbackStart time.Time
		if sampled {
			fallbackStart = time.Now()
		}
		inventory, err = n.readTickInventory(sampleCtx, pass, integrate, scratch)
		if sampled {
			n.load.motionPrelock[prelockFallback].observe(time.Since(fallbackStart))
		}
		now = time.Now()
	}
	if n.workIndex != nil && n.config.FusedWorkTickRead && pass != tickEvents {
		n.load.workTickSample.observeFusion(inventory.stats)
	}
	records, work := inventory.records, inventory.work
	var top *meshTopology
	var writer *authority.MotionWriter
	// Both candidate selection and execution use the same cutoff.
	topologyAttempted := err == nil
	if topologyAttempted {
		withMotion := adopted || integrate && n.hasLocalMotion(work, now)
		top, writer, err = n.sampledTopology(sampleCtx, before, inventory.revision, revisioned, withMotion, inventory.topology)
	}
	if inventory.stats.MarkerAttempted && pass != tickEvents {
		n.load.workTickSample.observe(inventory.stats, topologyAttempted, inventory.topology != nil)
	}
	endSample(err)
	n.observePassStage(pass, tickStageSample, sampleStart, err)
	if err != nil {
		return nil, err
	}
	if writer != nil {
		if n.config.StickyMotionSampledPageGuardBudget {
			writer.EnableSampledPageGuardBudget()
		}
		if n.config.StickyMotionGuardedStopBatch {
			writer.EnableGuardedStops()
		}
		if n.config.StickyMotionGuardedOverlayPrune {
			writer.EnableGuardedOverlayPrune(func(rows, bytes uint64) {
				n.load.motionBatches.guardOverlaysPruned.Add(rows)
				n.load.motionBatches.guardOverlayBytesSaved.Add(bytes)
			})
		}
	}
	motionStart := time.Now()
	motionCtx, endMotion := telemetry.StartWorkerSpan(ctx, "world.tick.motion_batch")
	var failures error
	var motionReadback bool
	var legacyPending [authority.MaxMotionBatch]authority.Record
	var legacyIndices [authority.MaxMotionBatch]int
	pending, indices := legacyPending[:], legacyIndices[:]
	batchSize := n.config.MotionBatchSize()
	if writer != nil && n.config.StickyMotionPageGuards {
		batchSize = n.motionPageGuardCandidateLimit()
		if n.config.StickyMotionLargePageGuardBatch {
			batchSize = min(batchSize, len(records))
		}
		pending = make([]authority.Record, batchSize)
		indices = make([]int, batchSize)
	}
	var jobs []int
	size := 0
	var velocityCommits, coldCommits []tickVelocityCommit
	if q != nil && integrate && (writer != nil || n.config.StickyMotionColdVelocityBatch) {
		var acceptsCold func(authority.Record) bool
		if n.config.StickyMotionColdVelocityBatch {
			acceptsCold = n.canStartColdVelocity
		}
		claimedVelocities, coldVelocities, fallbackVelocities = q.claimForTick(records, func(record authority.Record) bool {
			return writer != nil && writer.Accepts(record, now, step)
		}, acceptsCold)
		if n.config.StickyMotionGuardedVelocityPrecheck {
			compatible := claimedVelocities[:0]
			for _, request := range claimedVelocities {
				index, found := findTickVelocityCandidate(records, request.input.Command.Target)
				accepted := false
				if found {
					if n.config.StickyMotionGuardedVelocityPlanReuse {
						request.plan, accepted = writer.PrepareGuardedVelocityInput(records[index], request.input, now, step)
						if request.plan != nil {
							n.load.motionBatches.guardInputsPlanned.Add(1)
						}
					} else {
						accepted = writer.AcceptsGuardedVelocityInput(records[index], request.input, now, step)
					}
				}
				if accepted {
					compatible = append(compatible, request)
				} else {
					fallbackVelocities = append(fallbackVelocities, request)
					n.load.motionBatches.guardInputsReleased.Add(1)
				}
			}
			claimedVelocities = compatible
		}
		velocityQueueSampled = true
	}
	flushed := false
	flush := func(count int, last bool) {
		if count == 0 {
			return
		}
		if n.config.StickyMotionLargePageGuardBatch {
			var inputBuffer [maxTickVelocityClaim]authority.MotionVelocityInput
			inputs := inputBuffer[:len(claimedVelocities)]
			for i, request := range claimedVelocities {
				inputs[i] = request.motionInput()
			}
			count = writer.FittingV2PageGuardedBatch(pending[:count], inputs, now, step)
		}
		var batchInputs [maxTickVelocityClaim]*tickVelocityRequest
		selected := batchInputs[:0]
		remaining := claimedVelocities[:0]
		for _, request := range claimedVelocities {
			if _, found := findTickVelocityCandidate(pending[:count], request.input.Command.Target); found {
				selected = append(selected, request)
			} else {
				remaining = append(remaining, request)
			}
		}
		claimedVelocities = remaining
		var handled bool
		if n.config.StickyMotionFuseColdVelocity && !flushed && last && count == size && writer != nil {
			result, consumed, err := n.tryFuseTickColdVelocity(motionCtx, writer, records, pending[:count], selected, coldVelocities, now)
			if consumed {
				handled = true
				coldVelocities = nil
				if err != nil {
					failures = errors.Join(failures, err)
				} else {
					n.acknowledgeGuardedMotion(records, result.motion, indices[:count])
					coldCommits = result.cold
					velocityCommits = append(velocityCommits, result.warm...)
					velocityCommits = append(velocityCommits, result.cold...)
				}
			}
		}
		flushed = true
		if !handled && len(selected) != 0 {
			updated, commits, err := n.commitTickVelocities(motionCtx, writer, pending[:count], selected, now)
			switch {
			case err != nil:
				// An unknown acknowledgement is terminal for this entire batch.
				failures = errors.Join(failures, err)
				handled = true
			case updated != nil:
				n.acknowledgeGuardedMotion(records, updated, indices[:count])
				velocityCommits = append(velocityCommits, commits...)
				handled = true
			default:
				fallbackVelocities = append(fallbackVelocities, selected...)
			}
		}
		if !handled {
			readback, err := n.flushMotion(motionCtx, writer, records, pending[:count], indices[:count], now, &jobs)
			motionReadback = motionReadback || readback
			if err != nil {
				failures = errors.Join(failures, err)
			}
		}
		if count < size {
			// Carry uncommitted rows into the next batch.
			n.load.motionBatches.splits.Add(1)
			copy(pending[:], pending[count:size])
			copy(indices[:], indices[count:size])
		}
		size -= count
	}
	abortMotion := func(err error) (*motionTick, error) {
		failures = errors.Join(failures, err)
		n.completeTickVelocities(velocityCommits, err)
		endMotion(failures)
		n.observePassStage(pass, tickStageMotionBatch, motionStart, failures)
		return nil, failures
	}
	// The queue above still sees the complete inventory. Its cold writes run
	// after this scan, so cached stationary slots cannot yet have changed.
	for start, end := work.NextPreMotionSpan(0); start < end; start, end = work.NextPreMotionSpan(end) {
		for offset, record := range records[start:end] {
			if err := ctx.Err(); err != nil {
				return abortMotion(err)
			}
			i := start + offset
			if record.Deleted {
				continue
			}
			if record.Authority.Node != n.member.Node {
				if n.canResumeIncoming(record) {
					jobs = append(jobs, i)
				}
				continue
			}
			if writer != nil && writer.Accepts(record, now, step) {
				if size == batchSize {
					count := size
					if !n.config.StickyMotionPageGuards {
						count = writer.FittingBatch(pending[:size])
					} else if n.config.StickyMotionGuardedStopBatch {
						count = writer.PageGuardBatchBoundary(pending[:size], record.Authority.Entity)
					} else if len(claimedVelocities) != 0 {
						// Applying an input advances the whole page's base guard.
						// Carry the tail page when following rows share that guard.
						boundary := writer.PageGuardBatchBoundary(pending[:size], record.Authority.Entity)
						for _, request := range claimedVelocities {
							if _, found := findTickVelocityCandidate(pending[boundary:size], request.input.Command.Target); found {
								count = boundary
								break
							}
						}
					}
					flush(count, false)
				}
				pending[size], indices[size] = record, i
				size++
				continue
			}
			if !n.owns(record) || (record.Migration != nil && unfinished(record.Migration.Stage)) {
				jobs = append(jobs, i)
				continue
			}
			if record.HasDueTimer(now) {
				if pass&tickEvents != 0 {
					jobs = append(jobs, i)
				}
			} else if integrate && record.State.Velocity != (foundation.Vec2{}) {
				jobs = append(jobs, i)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return abortMotion(err)
	}
	for size != 0 {
		if err := ctx.Err(); err != nil {
			return abortMotion(err)
		}
		flush(size, true)
	}
	// Motion batches and slow jobs touch only the classified complement.
	// Carry exact cold-start replacements through publication and load sampling.
	if len(coldVelocities) != 0 {
		if err := ctx.Err(); err != nil {
			return abortMotion(err)
		}
		coldWriter := writer
		if failures != nil && n.config.StickyMotionColdStopProof {
			coldWriter = nil
		}
		commits, fallback, err := n.commitColdTickVelocityCohorts(motionCtx, records, top.revision, coldVelocities, inventory.topology, coldWriter)
		coldCommits = commits
		velocityCommits = append(velocityCommits, commits...)
		fallbackVelocities = append(fallbackVelocities, fallback...)
		coldVelocities = nil
		if err != nil {
			failures = errors.Join(failures, err)
		}
	}
	if failures == nil && n.config.StickyMotionAckRosterStamp {
		inventory.topology.PublishRosterAcknowledgements(writer)
	}
	keepVelocityProofs = failures == nil
	endMotion(failures)
	n.observePassStage(pass, tickStageMotionBatch, motionStart, failures)
	if adopted && (errors.Is(failures, authority.ErrFenced) || errors.Is(failures, authoritykv.ErrClusterChanged)) {
		n.completeTickVelocities(velocityCommits, failures)
		return nil, failures
	}
	return &motionTick{
		records: records, work: work, jobs: jobs, now: now, topologyRevision: top.revision, motionReadback: motionReadback,
		publicationRows: tickRowsAfterMotion(work, coldCommits, failures), velocityCommits: velocityCommits,
	}, failures
}

func (n *Node) motionPageGuardCandidateLimit() int {
	if n.config.StickyMotionSampledPageGuardBudget {
		return authority.MaxSampledPageGuardMotionBatch
	}
	if n.config.StickyMotionLargePageGuardBatch {
		return authority.MaxLargePageGuardMotionBatch
	}
	return authority.MaxPageGuardMotionBatch
}

type tickInventory struct {
	records  []authority.Record
	work     authority.WorkSnapshot
	revision int64
	topology *authority.WorkTickTopology
	stats    authority.WorkTickSampleStats
}

func (n *Node) cachedTickAdmission() bool {
	cached := n.topology.Load()
	if cached == nil {
		return true
	}
	_, err := n.activeAssignment(cached)
	return err == nil
}

// readTickInventory only reads authority state. WorkIndex may retain its
// revisioned proof caches, which a new inventory verifies at its own revision.
func (n *Node) readTickInventory(ctx context.Context, pass tickPass, integrate bool, scratch *authority.WorkTickScratch) (tickInventory, error) {
	var sample tickInventory
	var err error
	if n.workIndex != nil {
		switch {
		case n.config.EventWorkMarkerDelta && !integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForMarkerDeltaEventTick(ctx, n.identity())
		case pass == tickEvents && n.config.FusedWorkTickRead:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForFusedEventPoll(ctx, n.identity())
		case n.config.StickyMotionScalarColdInventory && integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForCompactMotionWorkerTickInto(ctx, n.member, n.config.StickyMotionGuardReuseRebase, scratch)
		case n.config.StandbyColdReadParallelism > 1 && integrate && n.configuredStandby():
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForStandbyColdMotionTick(ctx, n.identity(), n.config.StandbyColdReadParallelism)
		case n.config.StickyMotionGuardReuseRebase && integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForCompactMotionGuardReuseWithRebase(ctx, n.identity())
		case n.config.StickyMotionGuardReuse && integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForCompactMotionGuardReuse(ctx, n.identity())
		case n.config.StickyMotionCompactReadFusion && integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForCompactMotionReadFusion(ctx, n.identity())
		case n.config.StickyMotionBaseHints && integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForCompactMotionBaseHints(ctx, n.identity())
		case n.config.StickyMotionMarkerDelta && integrate:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, n.identity(), n.config.StickyMotionMarkerPrefetch)
		case n.config.RevisionHintedWorkRead:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForRevisionHintedFusedTick(ctx, n.identity(), integrate)
		case n.config.FusedWorkTickRead:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForFusedTick(ctx, n.identity(), integrate)
		default:
			sample.work, sample.topology, sample.stats, err = n.workIndex.ListForTick(ctx, n.identity(), integrate)
		}
		sample.records, sample.revision = sample.work.Records, sample.work.Revision
	} else {
		sample.records, sample.revision, err = n.store.ListTickRevision(ctx, integrate)
		sample.work.Records = sample.records
	}
	return sample, err
}

func (n *Node) hasLocalMotion(work authority.WorkSnapshot, now time.Time) bool {
	for start, end := work.NextPreMotionSpan(0); start < end; start, end = work.NextPreMotionSpan(end) {
		span := work.Records[start:end]
		for i := range span {
			record := &span[i]
			if record.State.Velocity != (foundation.Vec2{}) && n.owns(*record) && record.BeforeMotion(now) {
				return true
			}
		}
	}
	return false
}

func (n *Node) sampledTopology(ctx context.Context, before *meshTopology, revision int64, revisioned, withMotion bool, workTopology *authority.WorkTickTopology) (
	*meshTopology, *authority.MotionWriter, error,
) {
	var top *meshTopology
	var writer *authority.MotionWriter
	var err, motionErr error
	if withMotion || workTopology != nil {
		var state authority.TopologyState
		if workTopology != nil {
			state, writer, motionErr = workTopology.Topology(ctx, withMotion)
		} else {
			state, writer, motionErr = n.store.PrepareMotionWithTopology(ctx, n.identity())
		}
		if state.Revision == 0 {
			return nil, nil, motionErr
		}
		top, err = n.adoptTopology(state)
		if err == nil && workTopology != nil && top.revision != state.Revision {
			return nil, nil, ErrTopologyChanging
		}
	} else {
		top, err = n.currentTopology(ctx)
	}
	if err != nil {
		return nil, nil, err
	}
	// The prefix and all later canonical rows share the latest topology if
	// its key did not change after the prefix. A freeze and thaw changes
	// the key revision even when the public routing version stays stable.
	if top.revision <= 0 || (revisioned && top.revision > revision) ||
		(!revisioned && top.revision != before.revision) ||
		(writer != nil && writer.TopologyRevision() != top.revision) {
		return nil, nil, ErrTopologyChanging
	}
	_, err = n.activeAssignment(top)
	return top, writer, errors.Join(err, motionErr)
}

func (n *Node) flushMotion(ctx context.Context, writer *authority.MotionWriter, records, pending []authority.Record,
	indices []int, now time.Time, jobs *[]int,
) (bool, error) {
	var remember func(foundation.EntityID, authority.MotionVelocityProof)
	if n.config.DurableMotionAckVelocity {
		remember = n.velocityProofs.remember
	}
	if n.config.StickyMotionPageGuards {
		n.load.motionBatches.guardAttempted.Add(1)
		updated, applied, err := writer.TryCommitPageGuarded(ctx, pending, now, n.cadence().TickInterval, remember)
		if err != nil {
			if errors.Is(err, authoritykv.ErrResultUnknown) {
				n.load.motionBatches.unknown.Add(1)
			}
			return false, err
		}
		if applied {
			n.load.motionBatches.guardApplied.Add(1)
			n.acknowledgeGuardedMotion(records, updated, indices)
			return false, nil
		}
		n.load.motionBatches.guardFallback.Add(1)
	}
	return n.flushLegacyMotion(ctx, writer, records, pending, indices, now, jobs, remember)
}

func (n *Node) acknowledgeGuardedMotion(records, updated []authority.Record, indices []int) {
	if n.config.StickyMotionGuardedStopBatch {
		var stopped uint64
		for _, record := range updated {
			// All guard candidates arrived as moving rows. A zero velocity
			// in an acknowledged result is an applied kinematic stop.
			if record.State.Velocity == (foundation.Vec2{}) {
				stopped++
			}
		}
		if stopped != 0 {
			n.load.motionBatches.guardStopsCommitted.Add(stopped)
		}
	}
	n.acknowledgeMotion(records, updated, indices)
}

func (n *Node) acknowledgeMotion(records, updated []authority.Record, indices []int) {
	n.load.motionBatches.acknowledged.Add(1)
	n.load.motionBatches.rows.Add(uint64(len(updated)))
	for i, next := range updated {
		records[indices[i]] = next
	}
}

func (n *Node) flushLegacyMotion(ctx context.Context, writer *authority.MotionWriter, records, pending []authority.Record,
	indices []int, now time.Time, jobs *[]int, remember func(foundation.EntityID, authority.MotionVelocityProof),
) (bool, error) {
	fits := writer.FittingBatch(pending)
	if n.config.StickyMotionPageGuards {
		fits = min(fits, n.config.MotionBatchSize())
	}
	if fits < len(pending) {
		n.load.motionBatches.splits.Add(1)
		leftReadback, left := n.flushLegacyMotion(ctx, writer, records, pending[:fits], indices[:fits], now, jobs, remember)
		rightReadback, right := n.flushLegacyMotion(ctx, writer, records, pending[fits:], indices[fits:], now, jobs, remember)
		return leftReadback || rightReadback, errors.Join(left, right)
	}
	updated, readback, err := writer.CommitWithVelocityProofs(ctx, pending, now, n.cadence().TickInterval, remember)
	if err == nil {
		n.acknowledgeMotion(records, updated, indices)
		return readback, nil
	}
	// These failures establish that the transaction applied none of its
	// writes. Isolate the offending row so unrelated movers can progress.
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		n.load.motionBatches.unknown.Add(1)
		return false, err
	}
	if !errors.Is(err, authority.ErrConflict) &&
		!errors.Is(err, authority.ErrMotionLimit) && !errors.Is(err, authority.ErrMotionRecord) && !errors.Is(err, entity.ErrExhausted) {
		return false, err
	}
	if len(pending) > 1 {
		n.load.motionBatches.splits.Add(1)
		middle := len(pending) / 2
		leftReadback, left := n.flushLegacyMotion(ctx, writer, records, pending[:middle], indices[:middle], now, jobs, remember)
		rightReadback, right := n.flushLegacyMotion(ctx, writer, records, pending[middle:], indices[middle:], now, jobs, remember)
		return leftReadback || rightReadback, errors.Join(left, right)
	}
	if !errors.Is(err, authority.ErrMotionLimit) {
		return false, err
	}
	// Run the scalar fallback outside the current-cell write barrier.
	*jobs = append(*jobs, indices[0])
	return false, nil
}

func (n *Node) tickEntity(ctx context.Context, current authority.Record, now time.Time, pass tickPass) (authority.Record, error) {
	if pass&tickEvents != 0 {
		next, err := n.fireDueTimers(ctx, current, now)
		if err != nil {
			return next, err
		}
		current = next
	}
	// In split-cadence Hybrid, a due timer can hold one entity's velocity.
	// Recheck the canonical row after taking its write stripe.
	if pass&tickMotion == 0 || n.config.SimulationMode == simulation.EventDriven ||
		!n.owns(current) || !current.BeforeMotion(now) {
		return current, nil
	}
	command := current.ConstrainedMotionCommand(n.config.Bounds, n.cadence().TickInterval, n.motionConstraint)
	return n.applyDurable(ctx, current, command, current.Timers, nil)
}

func (n *Node) fireDueTimers(ctx context.Context, current authority.Record, now time.Time) (authority.Record, error) {
	// Consume due timers one by one using the same authoritative commit
	// and receipt transaction as external commands.
	var directCutoff time.Time
	if n.config.DurableEventTimerTransfer {
		directCutoff = now
	}
	for len(current.Timers) > 0 && n.owns(current) && !current.Deleted {
		due := current.DueTimerIndex(now)
		if due < 0 {
			break
		}
		timer := current.Timers[due]
		key, err := timer.FiringKey()
		if err != nil {
			return current, err
		}
		remaining := make([]authority.Timer, 0, len(current.Timers)-1)
		remaining = append(remaining, current.Timers[:due]...)
		remaining = append(remaining, current.Timers[due+1:]...)
		next, err := n.applyDurableAt(ctx, current, timer.Command, remaining, &key, directCutoff)
		if errors.Is(err, entity.ErrVersionConflict) {
			// This application precondition has expired. Observe the failed
			// timer once and let later events proceed in deadline order.
			next, err = n.store.Commit(ctx, n.identity(), current, authority.Update{
				State: current.State, Timers: remaining, Key: &key, Outcome: authority.Skipped, Effect: &timer.Command,
			})
		}
		if err != nil {
			return current, err
		}
		if n.config.EventDeadlineWorkIndex {
			n.load.deadlineIndex.settlementDelay.observe(max(0, time.Since(timer.At)))
		}
		// A delegated timer can be confirmed from its permanent receipt after
		// another handoff returned the entity here. Publish the returned row,
		// then let the next Tick sample its new authority epoch.
		if n.config.DurableEventTimerTargetFinalize && current.Authority.Epoch != next.Authority.Epoch && n.owns(next) {
			return next, nil
		}
		current = next
	}
	return current, nil
}

func peerCommandError(err error) error {
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
		return status
	}
	return fmt.Errorf("%w: %w", ErrPeerUnavailable, err)
}
