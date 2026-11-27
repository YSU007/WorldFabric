package meshnode

import (
	"context"
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	readyBatchPath    = "/internal/v3/ready-batch"
	activateBatchPath = "/internal/v3/activate-batch"
)

type tickHandoffTask struct {
	cell    foundation.CellID
	indices []int
}

type tickHandoffBatch struct {
	target  mesh.Member
	indices []int
	skipped []int
	notice  mesh.MigrationBatchNotice
}

func (n *Node) batchDestination(r authority.Record, top *meshTopology, now time.Time) (foundation.CellID, entity.Command) {
	if top == nil || n.config.SimulationMode == simulation.EventDriven || !n.owns(r) || !r.BeforeMotion(now) {
		return "", entity.Command{}
	}
	command := r.MotionCommand(top.value.Bounds, n.config.TickInterval)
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
	top, err := n.currentTopology(ctx)
	if err != nil {
		return tickHandoffBatch{}, err
	}
	assignment, ok := top.byCell[task.cell]
	if !ok || assignment.Node == n.member.Node {
		return tickHandoffBatch{}, authority.ErrConflict
	}
	target, err := n.targetMember(ctx, assignment.Node, "")
	if err != nil {
		return tickHandoffBatch{}, err
	}
	batch := tickHandoffBatch{target: target, notice: mesh.MigrationBatchNotice{Source: n.identity()}}
	targetActor := mesh.Identity{Node: target.Node, Incarnation: target.Incarnation}
	ids := make([]foundation.EntityID, len(task.indices))
	for i, index := range task.indices {
		ids[i] = records[index].Authority.Entity
	}
	unlock := n.holdHandoffStripes(ids)
	defer unlock()
	current, err := n.store.ReadHandoffBatch(ctx, ids)
	if err != nil {
		return tickHandoffBatch{}, err
	}
	starts := make([]authority.HandoffBatchStart, 0, len(current))
	for i, record := range current {
		cell, command := n.batchDestination(record, top, now)
		if cell != task.cell {
			batch.skipped = append(batch.skipped, task.indices[i])
			continue
		}
		destination := record.State
		if err := destination.ApplyKinematics(command); err != nil {
			return tickHandoffBatch{}, err
		}
		id, err := randomID()
		if err != nil {
			return tickHandoffBatch{}, err
		}
		move := authority.Migration{ID: id, Target: targetActor, TargetCell: cell,
			GeometryVersion: top.value.Version, Destination: destination}
		starts = append(starts, authority.HandoffBatchStart{Expected: record, Request: move})
		batch.indices = append(batch.indices, task.indices[i])
		batch.notice.Moves = append(batch.notice.Moves, mesh.MigrationNotice{Entity: record.Authority.Entity, MigrationID: id})
	}
	if len(starts) < 2 {
		return tickHandoffBatch{}, authority.ErrHandoffBatchLimit
	}
	_, err = n.store.BeginBatch(ctx, n.identity(), starts)
	return batch, err
}

func (n *Node) runTickHandoffBatch(ctx context.Context, records []authority.Record, task tickHandoffTask, now time.Time) error {
	started := time.Now()
	batch, err := n.beginTickHandoffBatch(ctx, records, task, now)
	n.load.observeHandoffBatchStage(handoffBatchPrepare, started, err)
	if ctx.Err() != nil && len(batch.indices) == 0 {
		return ctx.Err()
	}
	if len(batch.indices) == 0 || errors.Is(err, authority.ErrHandoffBatchLimit) ||
		errors.Is(err, authority.ErrConflict) || errors.Is(err, authority.ErrFenced) {
		return n.runScalarHandoffJobs(ctx, records, task.indices, now)
	}
	participants := uint64(len(batch.indices))
	n.load.handoffBatches.Add(1)
	n.load.batchedHandoffs.Add(participants)
	n.load.handoffs.Add(participants)
	if err == nil {
		err = n.executeHandoffBatch(ctx, records, batch)
	}
	if err != nil {
		n.load.handoffBatchRecoveries.Add(1)
		err = n.reconcileHandoffBatch(ctx, records, batch, err)
	}
	n.load.handoffNanos.Add(int64(time.Since(started)) * int64(participants))
	return errors.Join(err, n.runScalarHandoffJobs(ctx, records, batch.skipped, now))
}

func (n *Node) runScalarHandoffJobs(ctx context.Context, records []authority.Record, indices []int, now time.Time) error {
	var failures error
	for _, i := range indices {
		next, err := n.runTickJob(ctx, records[i], now)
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

func (n *Node) executeHandoffBatch(ctx context.Context, records []authority.Record, batch tickHandoffBatch) error {
	target := mesh.Identity{Node: batch.target.Node, Incarnation: batch.target.Incarnation}
	refs := batchRefs(batch.notice.Moves)
	started := time.Now()
	for _, stage := range []authority.Stage{authority.Frozen, authority.Transferring} {
		if _, err := n.store.AdvanceBatch(ctx, n.identity(), batch.notice.Source, target, refs, stage); err != nil {
			n.load.observeHandoffBatchStage(handoffBatchFreeze, started, err)
			return err
		}
	}
	n.load.observeHandoffBatchStage(handoffBatchFreeze, started, nil)

	started = time.Now()
	readyErr := n.callHandoffBatch(ctx, batch, readyBatchPath)
	n.load.observeHandoffBatchStage(handoffBatchReady, started, readyErr)

	// Commit checks durable Ready and both members, even if the peer's
	// response was delayed, lost, or acknowledged before writing Ready.
	started = time.Now()
	committed, err := n.store.AdvanceBatch(ctx, n.identity(), batch.notice.Source, target, refs, authority.Committed)
	n.load.observeHandoffBatchStage(handoffBatchCommit, started, err)
	if err != nil {
		return errors.Join(readyErr, err)
	}
	for i, record := range committed {
		records[batch.indices[i]] = record
	}
	// Wait for target publication when reachable. A lost notice or
	// acknowledgement is recoverable from the durable owner and work index.
	started = time.Now()
	err = n.callHandoffBatch(ctx, batch, activateBatchPath)
	n.load.observeHandoffBatchStage(handoffBatchActivate, started, err)
	return nil
}

func (n *Node) reconcileHandoffBatch(ctx context.Context, records []authority.Record, batch tickHandoffBatch, cause error) error {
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
		if record.Migration == nil || record.Migration.ID != batch.notice.Moves[i].MigrationID {
			// The begin may have been applied and later superseded. Never
			// treat an ambiguous transfer as a new tick movement.
			records[index] = record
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
	return mesh.Call(attempt, n.http, batch.target.Endpoint, path, n.config.Secret, batch.notice, nil)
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
		_, err := n.store.AdvanceBatch(ctx, n.identity(), notice.Source, n.identity(), refs, stage)
		return err
	}
	// Activation publishes an already committed snapshot. It never
	// changes the authority row, so local motion need not yield its lock.
	confirmed, err := n.store.ConfirmHandoffBatch(ctx, n.identity(), notice.Source, refs)
	if err != nil {
		return err
	}
	return n.install(confirmed...)
}
