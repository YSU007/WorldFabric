package meshnode

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

const (
	readyBatchPath          = "/internal/v3/ready-batch"
	activateBatchPath       = "/internal/v3/activate-batch"
	finalizeMotionBatchPath = "/internal/v4/finalize-motion-batch"
)

type tickHandoffTask struct {
	cell    foundation.CellID
	indices []int
}

type tickHandoffBatch struct {
	prepared authority.TickHandoffPreparation
	target   mesh.Member
	indices  []int
	skipped  []int
	notice   mesh.MigrationBatchNotice
}

func (n *Node) batchDestination(r authority.Record, top *meshTopology, now time.Time) (foundation.CellID, entity.Command) {
	if top == nil || top.value.StickyOwnership || n.config.SimulationMode == simulation.EventDriven || !n.owns(r) || !r.BeforeMotion(now) {
		return "", entity.Command{}
	}
	command := r.ConstrainedMotionCommand(top.value.Bounds, n.cadence().TickInterval, n.motionConstraint)
	if command.Kind != entity.Move {
		return "", entity.Command{}
	}
	cell, ok := top.partition.Locate(command.Vector)
	if !ok || cell == r.Authority.Cell {
		return "", entity.Command{}
	}
	return cell, command
}

func (n *Node) groupTickHandoffs(records []authority.Record, jobs []int, now time.Time) []tickHandoffTask {
	top := n.topology.Load()
	tasks := make([]tickHandoffTask, 0, len(jobs))
	pending := make(map[foundation.CellID]int)
	for _, i := range jobs {
		cell, _ := n.batchDestination(records[i], top, now)
		if batch, ok := pending[cell]; ok && len(tasks[batch].indices) < authority.MaxHandoffBatch {
			tasks[batch].indices = append(tasks[batch].indices, i)
			continue
		}
		if cell != "" {
			pending[cell] = len(tasks)
		}
		tasks = append(tasks, tickHandoffTask{cell: cell, indices: []int{i}})
	}
	return tasks
}

func (n *Node) holdHandoffStripes(ids []foundation.EntityID) func() {
	var used [authorityWriteStripes]bool
	for _, id := range ids {
		used[uint64(id)%authorityWriteStripes] = true
	}
	for stripe, use := range used {
		if use {
			n.authorityWrites[stripe].Lock()
		}
	}
	return func() {
		for stripe, use := range used {
			if use {
				n.authorityWrites[stripe].Unlock()
			}
		}
	}
}

// beginTickHandoffBatch refreshes the sample while holding the entity stripes.
// The stripes are released after durable preparation, before contacting peers.
func (n *Node) beginTickHandoffBatch(ctx context.Context, records []authority.Record, task tickHandoffTask, now time.Time) (tickHandoffBatch, error) {
	top := n.topology.Load()
	if top == nil {
		return tickHandoffBatch{}, authority.ErrConflict
	}
	assignment, ok := top.byCell[task.cell]
	if !ok || assignment.Node == n.member.Node {
		return tickHandoffBatch{}, authority.ErrConflict
	}

	ids := make([]foundation.EntityID, len(task.indices))
	moves := make([]authority.HandoffRef, len(task.indices))
	for i, index := range task.indices {
		ids[i] = records[index].Authority.Entity
		id, err := randomID()
		if err != nil {
			return tickHandoffBatch{}, err
		}
		moves[i] = authority.HandoffRef{Entity: ids[i], ID: id}
	}
	stripeStart := time.Now()
	unlock := n.holdHandoffStripes(ids)
	storeStart := time.Now()
	prepared, err := n.store.BeginTickHandoffBatch(ctx, n.identity(), authority.TickHandoffBatch{
		TargetNode: assignment.Node, TargetCell: task.cell, GeometryVersion: top.value.EffectiveGeometryVersion(),
		Cutoff: now, Step: n.cadence().TickInterval, Moves: moves, TargetCommit: n.config.DurableTargetCommit,
	})
	storeTime := time.Since(storeStart)
	unlock()
	n.load.handoffBatchPrepare[handoffPrepareStripeWait].observe(storeStart.Sub(stripeStart))
	n.load.handoffBatchPrepare[handoffPrepareAuthorityStore].observe(storeTime)
	batch := tickHandoffBatch{prepared: prepared, target: prepared.Target, notice: mesh.MigrationBatchNotice{Source: n.identity()}}
	for i, index := range task.indices {
		position := len(batch.indices)
		if position == len(prepared.Included) || prepared.Included[position] != i {
			batch.skipped = append(batch.skipped, index)
			continue
		}
		batch.indices = append(batch.indices, index)
		batch.notice.Moves = append(batch.notice.Moves, mesh.MigrationNotice{Entity: moves[i].Entity, MigrationID: moves[i].ID})
	}
	return batch, err
}

func (n *Node) runTickHandoffBatch(ctx context.Context, records []authority.Record, task tickHandoffTask, now time.Time, pass tickPass) (_ int64, handoffErr error) {
	ctx, endHandoff := telemetry.StartWorkerSpan(ctx, "world.handoff.batch")
	defer func() { endHandoff(handoffErr) }()
	started := time.Now()
	batch, err := n.beginTickHandoffBatch(ctx, records, task, now)
	n.load.observeHandoffBatchStage(handoffBatchPrepare, started, err)
	if len(batch.indices) == 0 {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			return 0, err
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, n.runScalarHandoffJobs(ctx, records, task.indices, now, pass)
	}
	participants := uint64(len(batch.indices))
	n.load.handoffBatches.Add(1)
	n.load.batchedHandoffs.Add(participants)
	n.load.handoffs.Add(participants)
	var witnessedTopology int64
	if err == nil {
		witnessedTopology, err = n.executeHandoffBatch(ctx, records, batch)
	}
	if err != nil {
		n.load.handoffBatchRecoveries.Add(1)
		err = n.reconcileHandoffBatch(ctx, records, batch, err)
	}
	n.load.handoffNanos.Add(int64(time.Since(started)) * int64(participants))
	if len(batch.skipped) != 0 {
		return 0, errors.Join(err, n.runScalarHandoffJobs(ctx, records, batch.skipped, now, pass))
	}
	return witnessedTopology, err
}

func (n *Node) runScalarHandoffJobs(ctx context.Context, records []authority.Record, indices []int, now time.Time, pass tickPass) error {
	var failures error
	for _, i := range indices {
		next, err := n.runTickJob(ctx, records[i], now, pass)
		records[i] = next
		if err != nil {
			failures = errors.Join(failures, err)
		}
	}
	return failures
}

func batchRefs(moves []mesh.MigrationNotice) []authority.HandoffRef {
	refs := make([]authority.HandoffRef, len(moves))
	for i, move := range moves {
		refs[i] = authority.HandoffRef{Entity: move.Entity, ID: move.MigrationID}
	}
	return refs
}

func (n *Node) executeHandoffBatch(ctx context.Context, records []authority.Record, batch tickHandoffBatch) (int64, error) {
	target := mesh.Identity{Node: batch.target.Node, Incarnation: batch.target.Incarnation}
	refs := batchRefs(batch.notice.Moves)
	if n.config.DurableTargetCommit && batch.prepared.Revision > 0 {
		started := time.Now()
		peerErr := n.callFinalizeMotionBatch(ctx, batch)
		n.load.observeHandoffBatchStage(handoffBatchTargetFinalize, started, peerErr)
		if peerErr == nil {
			// A peer response is only a hint. Retire source projections from
			// the current fenced records, never from the response.
			started = time.Now()
			confirmed, topology, err := n.store.ConfirmFinalizedTickHandoffProjection(ctx, target, batch.notice.Source, refs)
			n.load.observeHandoffBatchStage(handoffBatchFinalizeWitness, started, err)
			if err != nil {
				return 0, errors.Join(authoritykv.ErrResultUnknown, err)
			}
			for i, record := range confirmed {
				records[batch.indices[i]] = record
			}
			return topology.Revision, nil
		}
		if !missingFinalizeMotionBatchEndpoint(peerErr) {
			return 0, errors.Join(authoritykv.ErrResultUnknown, peerErr)
		}
	}
	// A confirmed fixed-Tick prepare already persisted Transferring.
	started := time.Now()
	readyErr := n.callHandoffBatch(ctx, batch, readyBatchPath)
	n.load.observeHandoffBatchStage(handoffBatchReady, started, readyErr)

	// Commit checks durable Ready and both members, even if the peer's
	// response was delayed, lost, or acknowledged before writing Ready.
	started = time.Now()
	committed, err := n.store.CommitTickHandoffBatch(ctx, n.identity(), batch.notice.Source, target, refs, batch.prepared)
	n.load.observeHandoffBatchStage(handoffBatchCommit, started, err)
	if err != nil {
		return 0, errors.Join(readyErr, err)
	}
	for i, record := range committed {
		records[batch.indices[i]] = record
	}
	// Wait for target publication when reachable. A lost notice or
	// acknowledgement is recoverable from the durable owner and work index.
	started = time.Now()
	err = n.callHandoffBatch(ctx, batch, activateBatchPath)
	n.load.observeHandoffBatchStage(handoffBatchActivate, started, err)
	if err != nil {
		for _, record := range committed {
			n.recordHandoffNoticeFailure(ctx, record, runtimeevents.ActivationFailed, "batch_activation", err)
		}
	}
	return 0, nil
}

func (n *Node) reconcileHandoffBatch(ctx context.Context, records []authority.Record, batch tickHandoffBatch, cause error) (reconcileErr error) {
	ctx, endReconcile := telemetry.StartWorkerSpan(ctx, "world.handoff.reconcile")
	defer func() { endReconcile(reconcileErr) }()
	ids := make([]foundation.EntityID, len(batch.notice.Moves))
	for i, item := range batch.notice.Moves {
		ids[i] = item.Entity
	}
	current, err := n.store.ReadHandoffBatch(ctx, ids)
	if err != nil {
		n.load.handoffFailures.Add(uint64(len(ids)))
		return errors.Join(cause, err)
	}
	var failures error
	for i, record := range current {
		index := batch.indices[i]
		if record.Migration == nil || record.Migration.ID != batch.notice.Moves[i].MigrationID ||
			record.Migration.Source != batch.notice.Source {
			// A later migration can supersede the canonical row before
			// reconciliation. Only an immutable outcome proves this
			// motion committed. Either way, never replay the old step.
			records[index] = record
			status, err := n.store.InspectMigration(ctx, ids[i], batch.notice.Moves[i].MigrationID)
			if err == nil && status.Evidence == authority.MigrationEvidenceTerminal &&
				status.Metadata.Stage == authority.Committed && status.Metadata.Source == batch.notice.Source {
				continue
			}
			n.load.handoffFailures.Add(1)
			failures = errors.Join(failures, fmt.Errorf("unresolved handoff %d: %w", ids[i], authoritykv.ErrResultUnknown))
			continue
		}
		unlock := n.lockAuthorityWrite(ids[i], false)
		next, err := n.driveMigration(ctx, record)
		unlock()
		records[index] = next
		if err != nil {
			n.load.handoffFailures.Add(1)
			failures = errors.Join(failures, err)
		}
	}
	if failures != nil {
		return errors.Join(cause, failures)
	}
	return nil
}

func (n *Node) callHandoffBatch(ctx context.Context, batch tickHandoffBatch, path string) error {
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err := mesh.Call(attempt, n.http, batch.target.Endpoint, path, n.config.Secret, batch.notice, nil)
	if err == nil && path == readyBatchPath {
		n.observePeerAck(mesh.Identity{Node: batch.target.Node, Incarnation: batch.target.Incarnation}, "handoff.batch.ready")
	}
	return err
}

func (n *Node) acceptHandoffBatch(ctx context.Context, notice mesh.MigrationBatchNotice, stage authority.Stage) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	if len(notice.Moves) == 0 || len(notice.Moves) > authority.MaxHandoffBatch {
		return entity.ErrInvalid
	}
	refs := batchRefs(notice.Moves)
	if stage == authority.TargetReady {
		return n.store.MarkHandoffBatchReady(ctx, n.identity(), notice.Source, refs)
	}
	// Activation publishes an already committed snapshot. It never
	// changes the authority row, so local motion need not yield its lock.
	confirmed, err := n.store.ConfirmHandoffBatch(ctx, n.identity(), notice.Source, refs)
	if err != nil {
		return err
	}
	return n.installHandoffProjection(ctx, "batch_activation_notice", confirmed...)
}

func (n *Node) callFinalizeMotionBatch(ctx context.Context, batch tickHandoffBatch) error {
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	err := mesh.Call(attempt, &client, batch.target.Endpoint, finalizeMotionBatchPath, n.config.Secret,
		mesh.FinalizeMotionBatchNotice{MigrationBatchNotice: batch.notice, PrepareRevision: batch.prepared.Revision}, &mesh.Empty{})
	if err == nil {
		n.observePeerAck(mesh.Identity{Node: batch.target.Node, Incarnation: batch.target.Incarnation}, "handoff.batch.finalize")
	}
	return err
}

func missingFinalizeMotionBatchEndpoint(err error) bool {
	// The default ServeMux missing-route responses have no mesh error code.
	// An application 404 speaks the protocol and may follow a write.
	var response *mesh.HTTPError
	return errors.As(err, &response) && response.Code == "http_error" &&
		(response.Status == http.StatusNotFound || response.Status == http.StatusMethodNotAllowed)
}

func (n *Node) acceptFinalizeMotionBatch(ctx context.Context, notice mesh.FinalizeMotionBatchNotice) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	if notice.PrepareRevision <= 0 || len(notice.Moves) == 0 || len(notice.Moves) > authority.MaxHandoffBatch {
		return entity.ErrInvalid
	}
	refs := batchRefs(notice.Moves)
	target := n.identity()
	if err := n.store.FinalizeTickHandoffBatch(ctx, target, notice.Source, refs, notice.PrepareRevision); err != nil {
		return err
	}
	// The write may already be durable. Treat confirmation or publication
	// failure as an uncertain peer response so the source reads its migration.
	confirmed, err := n.store.ConfirmFinalizedTickHandoffBatch(ctx, target, notice.Source, refs)
	if err != nil {
		return errors.Join(authoritykv.ErrResultUnknown, err)
	}
	if err := n.installHandoffProjection(ctx, "target_batch_finalize", confirmed...); err != nil {
		return errors.Join(authoritykv.ErrResultUnknown, err)
	}
	return nil
}
