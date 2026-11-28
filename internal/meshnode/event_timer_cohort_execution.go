package meshnode

import (
	"context"
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	dueTimerCohortReadyPath    = "/internal/v5/ready-timer-cohort"
	dueTimerCohortActivatePath = "/internal/v5/activate-timer-cohort"
)

type dueTimerCohort struct {
	begin  authority.DueTimerHandoffBatch
	notice mesh.TimerHandoffCohortNotice
	ids    []foundation.EntityID
	due    []time.Time
}

func (n *Node) nominateDueTimerCohort(records []authority.Record, task tickHandoffTask, cutoff time.Time) (dueTimerCohort, error) {
	top := n.topology.Load()
	if top == nil {
		return dueTimerCohort{}, authority.ErrConflict
	}
	target, found := top.byCell[task.cell]
	if !found {
		return dueTimerCohort{}, authority.ErrConflict
	}
	cohort := dueTimerCohort{
		begin: authority.DueTimerHandoffBatch{
			TargetNode: target.Node, TargetCell: task.cell, TopologyRevision: top.revision, Cutoff: cutoff,
		},
		notice: mesh.TimerHandoffCohortNotice{Source: n.identity()},
	}
	for _, i := range task.indices {
		record := records[i]
		cell, due := n.dueTimerDestination(record, top, cutoff)
		if cell != task.cell || due < 0 {
			return dueTimerCohort{}, authority.ErrConflict
		}
		timer := record.Timers[due]
		key, err := timer.FiringKey()
		if err != nil {
			return dueTimerCohort{}, err
		}
		migrationID, err := randomID()
		if err != nil {
			return dueTimerCohort{}, err
		}
		id := record.Authority.Entity
		ref := authority.DueTimerHandoffRef{HandoffRef: authority.HandoffRef{Entity: id, ID: migrationID}, Key: key}
		cohort.begin.Moves = append(cohort.begin.Moves, authority.DueTimerHandoffStart{DueTimerHandoffRef: ref, Revision: record.Revision})
		cohort.notice.Moves = append(cohort.notice.Moves, mesh.TimerHandoffNotice{
			MigrationNotice: mesh.MigrationNotice{Entity: id, MigrationID: migrationID}, OperationID: key.ID, Digest: key.Digest,
		})
		cohort.ids = append(cohort.ids, id)
		cohort.due = append(cohort.due, timer.At)
	}
	return cohort, nil
}

func dueTimerCohortRefs(notice mesh.TimerHandoffCohortNotice) []authority.DueTimerHandoffRef {
	refs := make([]authority.DueTimerHandoffRef, len(notice.Moves))
	for i, item := range notice.Moves {
		refs[i] = authority.DueTimerHandoffRef{
			HandoffRef: authority.HandoffRef{Entity: item.Entity, ID: item.MigrationID},
			Key:        authority.CommandKey{ID: item.OperationID, Digest: item.Digest},
		}
	}
	return refs
}

func (n *Node) runDueTimerCohort(ctx context.Context, records []authority.Record, task tickHandoffTask, cutoff time.Time) error {
	cohort, err := n.nominateDueTimerCohort(records, task, cutoff)
	if err != nil {
		return n.runScalarHandoffJobs(ctx, records, task.indices, cutoff, tickEvents)
	}
	started := time.Now()
	unlock := n.holdHandoffStripes(cohort.ids)
	target, _, err := n.store.BeginDueTimerHandoffBatch(ctx, n.identity(), cohort.begin)
	unlock()
	n.load.observeHandoffBatchStage(handoffBatchPrepare, started, err)
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
		// A known pre-commit failure leaves all rows available for the
		// scalar path, which re-observes each entity inside its stripe.
		if errors.Is(err, authority.ErrConflict) || errors.Is(err, authority.ErrHandoffBatchLimit) ||
			errors.Is(err, authority.ErrFrozen) || errors.Is(err, authority.ErrFenced) ||
			errors.Is(err, authority.ErrNotFound) || errors.Is(err, entity.ErrVersionConflict) ||
			errors.Is(err, entity.ErrInvalid) {
			return n.runScalarHandoffJobs(ctx, records, task.indices, cutoff, tickEvents)
		}
		return err
	}
	participants := uint64(len(task.indices))
	n.load.handoffs.Add(participants)
	n.load.batchedHandoffs.Add(participants)
	n.load.handoffBatches.Add(1)
	defer func() { n.load.handoffNanos.Add(int64(time.Since(started)) * int64(participants)) }()

	if err == nil {
		err = n.executeDueTimerCohort(ctx, records, task, cohort, target)
	}
	if err != nil {
		n.load.handoffBatchRecoveries.Add(1)
		err = n.reconcileDueTimerCohort(ctx, records, task, cohort, err)
	}
	return err
}

func (n *Node) executeDueTimerCohort(ctx context.Context, records []authority.Record, task tickHandoffTask,
	cohort dueTimerCohort, target mesh.Member,
) error {
	source := cohort.notice.Source
	identity := mesh.Identity{Node: target.Node, Incarnation: target.Incarnation}
	refs := dueTimerCohortRefs(cohort.notice)
	begin := time.Now()
	readyErr := n.callDueTimerCohort(ctx, target, cohort.notice, dueTimerCohortReadyPath)
	n.load.observeHandoffBatchStage(handoffBatchReady, begin, readyErr)

	// The authority transaction validates persistent Ready, including
	// when the target applied it and its RPC response was lost.
	begin = time.Now()
	_, err := n.store.AdvanceDueTimerHandoffBatch(ctx, source, source, identity, refs, authority.Committing)
	if err != nil {
		n.load.observeHandoffBatchStage(handoffBatchCommit, begin, err)
		return errors.Join(readyErr, err)
	}
	committed, err := n.store.AdvanceDueTimerHandoffBatch(ctx, source, source, identity, refs, authority.Committed)
	n.load.observeHandoffBatchStage(handoffBatchCommit, begin, err)
	if err != nil {
		return err
	}
	for i, record := range committed {
		records[task.indices[i]] = record
		n.observeCohortSettlement(record, cohort.due[i])
	}

	begin = time.Now()
	err = n.callDueTimerCohort(ctx, target, cohort.notice, dueTimerCohortActivatePath)
	n.load.observeHandoffBatchStage(handoffBatchActivate, begin, err)
	// Ownership and timer receipts have committed. The target's complete
	// inventory can republish if this notification loses its response.
	return nil
}

func (n *Node) reconcileDueTimerCohort(ctx context.Context, records []authority.Record, task tickHandoffTask,
	cohort dueTimerCohort, cause error,
) error {
	observed, err := n.store.ReadHandoffBatch(ctx, cohort.ids)
	if err != nil {
		n.load.handoffFailures.Add(uint64(len(cohort.ids)))
		return errors.Join(cause, err)
	}
	var failures error
	for i, record := range observed {
		id := cohort.ids[i]
		ref := cohort.begin.Moves[i]
		index := task.indices[i]
		records[index] = record
		m := record.Migration
		if m != nil && m.ID == ref.ID && m.Source == cohort.notice.Source && m.Key != nil && *m.Key == ref.Key {
			unlock := n.lockAuthorityWrite(id, false)
			next, driveErr := n.driveMigration(ctx, record)
			unlock()
			records[index] = next
			if driveErr == nil {
				n.observeCohortSettlement(next, cohort.due[i])
				continue
			}
			failures = errors.Join(failures, driveErr)
		} else {
			// A subsequent migration may have already replaced the canonical
			// metadata. Only the original timer's durable receipt can prove
			// that operation completed. Do not allocate another migration.
			found, readErr := n.store.LookupReceipt(ctx, id, ref.Key)
			if found && readErr == nil {
				continue
			}
			failures = errors.Join(failures, readErr, fmt.Errorf("timer cohort entity %d: %w", id, authoritykv.ErrResultUnknown))
		}
		n.load.handoffFailures.Add(1)
	}
	if failures != nil {
		return errors.Join(cause, failures)
	}
	return nil
}

func (n *Node) observeCohortSettlement(record authority.Record, at time.Time) {
	if record.Migration == nil {
		return
	}
	switch record.Migration.Stage {
	case authority.Committed, authority.Forwarding:
		n.load.deadlineIndex.settlementDelay.observe(max(0, time.Since(at)))
	}
	if n.config.EventWorkMarkerDepartures && n.workIndex != nil {
		n.workIndex.NoteEventMarkerDeparture(n.member.Node, record)
	}
}

func (n *Node) callDueTimerCohort(ctx context.Context, target mesh.Member, notice mesh.TimerHandoffCohortNotice, path string) error {
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return mesh.Call(attempt, n.http, target.Endpoint, path, n.config.Secret, notice, nil)
}

func (n *Node) acceptDueTimerCohort(ctx context.Context, notice mesh.TimerHandoffCohortNotice, stage authority.Stage) error {
	if n.store == nil || !n.config.DurableEventTimerCohorts {
		return ErrPersistentMode
	}
	if len(notice.Moves) < 2 || len(notice.Moves) > authority.MaxDueTimerHandoffBatch {
		return authority.ErrHandoffBatchLimit
	}
	refs := dueTimerCohortRefs(notice)
	if stage == authority.TargetReady {
		_, err := n.store.AdvanceDueTimerHandoffBatch(ctx, n.identity(), notice.Source, n.identity(), refs, stage)
		return err
	}
	records, topology, err := n.store.ConfirmDueTimerHandoffBatch(ctx, n.identity(), notice.Source, refs)
	if err != nil {
		return err
	}
	next, err := n.adoptTopology(topology)
	if err != nil {
		return err
	}
	if next.revision != topology.Revision {
		return ErrTopologyChanging
	}
	if _, err := n.activeAssignment(next); err != nil {
		return err
	}
	return n.install(records...)
}
