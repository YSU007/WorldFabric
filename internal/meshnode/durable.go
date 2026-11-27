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
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrPersistentMode = errors.New("operation requires durable mesh authority")
	ErrTimerCapacity  = errors.New("entity timer queue full")
)

func operationKey(prefix, id string, value any) (*authority.CommandKey, error) {
	if len(id) == 0 || len(id) > 96 || !utf8.ValidString(id) || strings.TrimSpace(id) != id {
		return nil, entity.ErrInvalid
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(encoded)
	return &authority.CommandKey{ID: prefix + id, Digest: hex.EncodeToString(hash[:])}, nil
}

func (n *Node) Command(ctx context.Context, request mesh.CommandRequest) (mesh.Authority, error) {
	if n.store == nil {
		return mesh.Authority{}, ErrPersistentMode
	}
	if err := request.Command.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	key, err := operationKey("command:", request.ID, request.Command)
	if err != nil {
		return mesh.Authority{}, err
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
	return result, nil
}

func (n *Node) commandLocal(ctx context.Context, expected authority.Record, request mesh.CommandRequest) (mesh.Authority, error) {
	key, err := operationKey("command:", request.ID, request.Command)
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
	concurrentMotion := n.config.ConcurrentMotionInput && n.config.DurableMotionRowCAS &&
		n.config.SimulationMode != simulation.EventDriven && command.Kind == entity.SetVelocity &&
		command.ExpectedVersion == 0 && command.ExpectedViewVersion == 0 && n.store.SupportsIndependentMotion()
	unlock := n.lockAuthorityWrite(command.Target, !concurrentMotion)
	defer unlock()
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
		top, err := n.currentTopology(ctx)
		if err != nil {
			return authority.Record{}, err
		}
		cell, found := top.partition.Locate(command.Vector)
		if !found {
			return authority.Record{}, world.ErrOutOfWorld
		}
		if cell != current.Authority.Cell {
			start := time.Now()
			result, err := n.moveAuthority(ctx, top, current, cell, change)
			n.load.handoffs.Add(1)
			n.load.handoffNanos.Add(int64(time.Since(start)))
			if err != nil {
				n.load.handoffFailures.Add(1)
			}
			return result, err
		}
	}
	return n.store.Commit(ctx, n.identity(), current, change)
}

type motionTick struct {
	records          []authority.Record
	work             authority.WorkSnapshot
	jobs             []int
	now              time.Time
	topologyRevision int64
	motionReadback   bool
}

func (n *Node) durableTick(ctx context.Context) error {
	sample, failures := n.sampleAndMove(ctx)
	if sample == nil {
		return failures
	}
	jobStart := time.Now()
	witnessedTopology, jobFailures := n.runTickJobs(ctx, sample.records, sample.jobs, sample.now)
	n.load.observeTickStage(tickStageEntityJobs, jobStart, jobFailures)
	publishStart := time.Now()
	// Slow jobs and motion readbacks can load fresh canonical rows after
	// sampling. Revision-acknowledged motion results were built under the
	// transaction's topology fence.
	if len(sample.jobs) != 0 || sample.motionReadback {
		if err := n.checkTickProjectionTopology(ctx, sample.topologyRevision, witnessedTopology); err != nil {
			n.load.observeTickStage(tickStagePublish, publishStart, err)
			return errors.Join(failures, jobFailures, err)
		}
	}
	n.collectCosts(sample.records)
	var publishErr error
	if n.workIndex != nil {
		publishErr = n.installWork(sample.work)
	} else {
		publishErr = n.install(sample.records...)
	}
	if publishErr == nil {
		n.markProjectedTopology(sample.topologyRevision)
	}
	n.load.observeTickStage(tickStagePublish, publishStart, publishErr)
	return errors.Join(failures, jobFailures, publishErr)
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

// Serialize ordinary local writes with the motion snapshot and commit.
// The independent-motion policy admits unversioned velocity commands.
// Slow jobs and oversized row fallbacks execute after releasing this lock.
func (n *Node) sampleAndMove(ctx context.Context) (*motionTick, error) {
	sampleStart := time.Now()
	n.motionMu.Lock()
	defer n.motionMu.Unlock()
	n.load.motionLockWait[motionLockTick].observe(time.Since(sampleStart))
	var records []authority.Record
	var work authority.WorkSnapshot
	var revision int64
	var before *meshTopology
	var err error
	revisioned := n.workIndex != nil || n.store.SupportsTickListRevision()
	// A cached inactive or frozen assignment only gives us a reason to
	// check admission before scanning. A current read can admit it again.
	var cachedAdmission error
	if cached := n.topology.Load(); cached != nil {
		_, cachedAdmission = n.activeAssignment(cached)
	}
	if !revisioned || cachedAdmission != nil {
		before, err = n.currentTopology(ctx)
		if err == nil {
			_, err = n.activeAssignment(before)
		}
		if err != nil {
			n.load.observeTickStage(tickStageSample, sampleStart, err)
			return nil, err
		}
	}
	integrate := n.config.SimulationMode != simulation.EventDriven
	var workTopology *authority.WorkTickTopology
	var workStats authority.WorkTickSampleStats
	if n.workIndex != nil {
		if n.config.FusedWorkTickRead {
			work, workTopology, workStats, err = n.workIndex.ListForFusedTick(ctx, n.identity(), integrate)
			n.load.workTickSample.observeFusion(workStats)
		} else {
			work, workTopology, workStats, err = n.workIndex.ListForTick(ctx, n.identity(), integrate)
		}
		records, revision = work.Records, work.Revision
	} else {
		records, revision, err = n.store.ListTickRevision(ctx, integrate)
	}
	var top *meshTopology
	var writer *authority.MotionWriter
	// Both candidate selection and execution use this cutoff for due timers.
	now := time.Now()
	topologyAttempted := err == nil
	if topologyAttempted {
		withMotion := integrate && n.hasLocalMotion(records, now)
		top, writer, err = n.sampledTopology(ctx, before, revision, revisioned, withMotion, workTopology)
	}
	if workStats.MarkerAttempted {
		n.load.workTickSample.observe(workStats, topologyAttempted, workTopology != nil)
	}
	n.load.observeTickStage(tickStageSample, sampleStart, err)
	if err != nil {
		return nil, err
	}
	motionStart := time.Now()
	var failures error
	var motionReadback bool
	var pending [authority.MaxMotionBatch]authority.Record
	var indices [authority.MaxMotionBatch]int
	batchSize := n.config.MotionBatchSize()
	var jobs []int
	size := 0
	flush := func() bool {
		if size == 0 {
			return true
		}
		readback, err := n.flushMotion(ctx, writer, records, pending[:size], indices[:size], now, &jobs)
		motionReadback = motionReadback || readback
		if err != nil {
			failures = errors.Join(failures, err)
		}
		size = 0
		return !errors.Is(err, authority.ErrMotionFence)
	}
	for i, record := range records {
		if err := ctx.Err(); err != nil {
			failures = errors.Join(failures, err)
			n.load.observeTickStage(tickStageMotionBatch, motionStart, failures)
			return nil, failures
		}
		if record.Deleted {
			continue
		}
		if record.Authority.Node != n.member.Node {
			if n.canResumeIncoming(record) {
				jobs = append(jobs, i)
			}
			continue
		}
		if writer != nil && writer.Accepts(record, now, n.config.TickInterval) {
			pending[size], indices[size] = record, i
			size++
			if size == batchSize && !flush() {
				n.load.observeTickStage(tickStageMotionBatch, motionStart, failures)
				return nil, failures
			}
			continue
		}
		if !n.owns(record) || record.HasDueTimer(now) || (integrate && record.State.Velocity != (foundation.Vec2{})) ||
			(record.Migration != nil && unfinished(record.Migration.Stage)) {
			jobs = append(jobs, i)
		}
	}
	accepted := flush()
	n.load.observeTickStage(tickStageMotionBatch, motionStart, failures)
	if !accepted {
		return nil, failures
	}
	return &motionTick{
		records: records, work: work, jobs: jobs, now: now, topologyRevision: top.revision, motionReadback: motionReadback,
	}, failures
}

func (n *Node) hasLocalMotion(records []authority.Record, now time.Time) bool {
	for i := range records {
		record := &records[i]
		if record.State.Velocity != (foundation.Vec2{}) && n.owns(*record) && record.BeforeMotion(now) {
			return true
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
	var updated []authority.Record
	var applied []bool
	var readback, usedRowCAS bool
	var err error
	if n.config.DurableMotionRowCAS {
		var result authority.IndependentMotionResult
		result, err = writer.CommitIndependent(ctx, pending, now, n.config.TickInterval)
		n.load.motionBatches.observeRowCAS(result, err)
		updated, applied, readback, usedRowCAS = result.Records, result.Applied, result.Readback, result.UsedRowCAS
	} else {
		updated, readback, err = writer.CommitWithReadback(ctx, pending, now, n.config.TickInterval)
	}
	if err == nil {
		rows := len(updated)
		for i, next := range updated {
			if applied != nil && !applied[i] {
				rows--
				continue
			}
			records[indices[i]] = next
		}
		if rows != 0 {
			n.load.motionBatches.acknowledged.Add(1)
			n.load.motionBatches.rows.Add(uint64(rows))
		}
		if rows != len(updated) {
			// A stale row may contain a velocity accepted after sampling.
			// Leave its next integration to a new Tick.
			return readback, authority.ErrConflict
		}
		return readback, nil
	}
	// These failures establish that the transaction applied none of its
	// writes. Isolate the offending row so unrelated movers can progress.
	if errors.Is(err, authoritykv.ErrResultUnknown) {
		n.load.motionBatches.unknown.Add(1)
		return false, err
	}
	if usedRowCAS || (!errors.Is(err, authority.ErrConflict) &&
		!errors.Is(err, authority.ErrMotionLimit) && !errors.Is(err, authority.ErrMotionRecord) && !errors.Is(err, entity.ErrExhausted)) {
		return false, err
	}
	if len(pending) > 1 {
		n.load.motionBatches.splits.Add(1)
		middle := len(pending) / 2
		leftReadback, left := n.flushMotion(ctx, writer, records, pending[:middle], indices[:middle], now, jobs)
		rightReadback, right := n.flushMotion(ctx, writer, records, pending[middle:], indices[middle:], now, jobs)
		return leftReadback || rightReadback, errors.Join(left, right)
	}
	if !errors.Is(err, authority.ErrMotionLimit) {
		return false, err
	}
	// Run the scalar fallback outside the current-cell write barrier.
	*jobs = append(*jobs, indices[0])
	return false, nil
}

func (n *Node) tickEntity(ctx context.Context, current authority.Record, now time.Time) (authority.Record, error) {
	// Before applying motion, consume due timers one by one using the same
	// authoritative commit and receipt transaction as external commands.
	for len(current.Timers) > 0 && n.owns(current) && !current.Deleted {
		due := 0
		for i, timer := range current.Timers {
			best := current.Timers[due]
			if timer.At.Before(best.At) || (timer.At.Equal(best.At) &&
				(timer.Group < best.Group || (timer.Group == best.Group && timer.ID < best.ID))) {
				due = i
			}
		}
		timer := current.Timers[due]
		if timer.At.After(now) {
			break
		}
		var key *authority.CommandKey
		var err error
		if timer.Group == "" {
			key, err = operationKey("fire:", timer.ID, timer.Command)
		} else {
			key, err = operationKey("fire-plan:"+timer.Group+":", timer.ID, timer.Command)
		}
		if err != nil {
			return current, err
		}
		remaining := make([]authority.Timer, 0, len(current.Timers)-1)
		remaining = append(remaining, current.Timers[:due]...)
		remaining = append(remaining, current.Timers[due+1:]...)
		next, err := n.applyDurable(ctx, current, timer.Command, remaining, key)
		if errors.Is(err, entity.ErrVersionConflict) {
			// This application precondition has expired. Observe the failed
			// timer once and let later events proceed in deadline order.
			next, err = n.store.Commit(ctx, n.identity(), current, authority.Update{
				State: current.State, Timers: remaining, Key: key, Outcome: authority.Skipped, Effect: &timer.Command,
			})
		}
		if err != nil {
			return current, err
		}
		current = next
	}
	s := current.State
	if !n.owns(current) || current.Deleted || n.config.SimulationMode == simulation.EventDriven || s.Velocity == (foundation.Vec2{}) {
		return current, nil
	}
	command := current.MotionCommand(n.config.Bounds, n.config.TickInterval)
	return n.applyDurable(ctx, current, command, current.Timers, nil)
}

func peerCommandError(err error) error {
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
		return status
	}
	return fmt.Errorf("%w: %w", ErrPeerUnavailable, err)
}
