package authority

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// MaxGuardedMotionCommands bounds the number of receipts attached to a motion transaction.
const MaxGuardedMotionCommands = 8

var (
	// ErrGuardedMotionReplay means an existing receipt matches. No motion was attempted.
	ErrGuardedMotionReplay = errors.New("guarded motion command already has a receipt")
	// ErrGuardedMotionDuplicate means a batch contains two commands for one entity.
	ErrGuardedMotionDuplicate = errors.New("guarded motion batch repeats a command target")
	// ErrGuardedMotionProof means the accepted fused sample does not prove
	// the supplied rows or command. No transaction was attempted.
	ErrGuardedMotionProof = errors.New("guarded motion lacks a matching fused proof")
)

// GuardedMotionCommand carries the original operation identity and admission condition.
type GuardedMotionCommand struct {
	Command   entity.Command
	Key       CommandKey
	Condition entity.PublicUintCondition
}

// CommitGuarded combines ordinary motion and at most one guarded command per
// entity in a single revision-acknowledged transaction. All rows must already
// be moving within this cell, and every guarded row must remain moving locally
// after its command. Inputs and published state are unchanged on rejection.
// A matching prior receipt rejects the group with ErrGuardedMotionReplay.
// An ErrResultUnknown response must be reconciled through the original
// receipts. This method never submits a second write for the same call.
//
// This entry point performs a dedicated exact read to prove guarded inputs.
// A Tick that already has a complete fused snapshot can share the same
// planning and commit code without first performing a second read.
func (w *MotionWriter) CommitGuarded(ctx context.Context, records []Record, commands []GuardedMotionCommand,
	now time.Time, step time.Duration,
) ([]Record, error) {
	batch, err := w.prepareGuardedMotion(records, commands, now, step)
	if err != nil {
		return nil, err
	}
	reader, canRead := w.store.kv.(authoritykv.ScopedStore)
	writer, canWrite := w.store.kv.(authoritykv.RevisionStore)
	if !canRead || !canWrite {
		return nil, ErrMotionLimit
	}

	values, err := reader.GetMany(ctx, batch.keys)
	if err != nil {
		return nil, guardedMotionLimit(err)
	}
	reads := &exactRead{kv: w.store.kv, values: make(map[string]authoritykv.Value, len(batch.keys))}
	for _, key := range batch.keys {
		reads.values[key] = authoritykv.Value{}
	}
	for _, value := range values {
		saved, requested := reads.values[value.Key]
		if !requested || saved.Revision != 0 || value.Revision < 1 {
			return nil, authoritykv.ErrUnavailable
		}
		reads.values[value.Key] = value
	}
	return w.commitGuardedMotion(ctx, writer, batch, reads, 0)
}

type guardedMotionBatch struct {
	rows   []Record
	guards map[int]GuardedMotionCommand
	keys   []string
	cutoff time.Time
	step   time.Duration
}

func (w *MotionWriter) prepareGuardedMotion(records []Record, commands []GuardedMotionCommand,
	now time.Time, step time.Duration,
) (guardedMotionBatch, error) {
	if len(records) == 0 || len(commands) == 0 || len(commands) > MaxGuardedMotionCommands ||
		len(records)+len(commands) > MaxMotionBatch {
		return guardedMotionBatch{}, ErrMotionLimit
	}
	rows := make([]Record, len(records))
	ids := make(map[foundation.EntityID]int, len(records))
	for i, expected := range records {
		row, err := w.capturedMotion(expected, now, step)
		if err != nil || row.MotionCommand(w.worldBounds, step).Kind != entity.Move {
			return guardedMotionBatch{}, ErrMotionRecord
		}
		id := row.Authority.Entity
		if _, exists := ids[id]; exists {
			return guardedMotionBatch{}, ErrMotionRecord
		}
		ids[id], rows[i] = i, row
	}
	keys := make([]string, 0, motionFenceChecks+2*len(commands))
	keys = append(keys, w.memberCheck.Key, w.topologyCheck.Key)
	guards := make(map[int]GuardedMotionCommand, len(commands))
	for _, guard := range commands {
		if err := guard.Condition.Validate(); err != nil {
			return guardedMotionBatch{}, err
		}
		key, err := validateVelocityCommand(guard.Key, guard.Command)
		if err != nil {
			return guardedMotionBatch{}, err
		}
		i, known := ids[guard.Command.Target]
		if !known {
			return guardedMotionBatch{}, ErrMotionRecord
		}
		if _, exists := guards[i]; exists {
			return guardedMotionBatch{}, ErrGuardedMotionDuplicate
		}
		guard.Key = key
		guards[i] = guard
		keys = append(keys, w.store.recordKey(guard.Command.Target), w.store.receiptKey(guard.Command.Target, key.ID))
	}
	return guardedMotionBatch{rows: rows, guards: guards, keys: keys, cutoff: now, step: step}, nil
}

func (w *MotionWriter) commitGuardedMotion(ctx context.Context, backend authoritykv.RevisionStore,
	batch guardedMotionBatch, reads *exactRead, readRevision int64,
) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, guards := batch.rows, batch.guards
	results := make([]Record, len(rows))
	checks := make([]authoritykv.Check, 0, motionFenceChecks+len(rows)+len(guards))
	checks = append(checks, w.memberCheck, w.topologyCheck)
	writes := make([]authoritykv.Write, 0, len(rows)+len(guards))
	newest := readRevision
	bytes := 0
	for _, check := range checks {
		saved, present := reads.values[check.Key]
		if !present || saved.Revision != check.Revision {
			return nil, ErrFenced
		}
		newest = max(newest, check.Revision)
		bytes += len(check.Key)
	}
	for i, captured := range rows {
		row := captured
		if guard, ok := guards[i]; ok {
			planned, receipt, err := w.planGuardedMotion(ctx, reads, captured, guard)
			if err != nil {
				return nil, err
			}
			row = planned
			checks = append(checks, authoritykv.Check{Key: receipt.Key})
			writes = append(writes, receipt)
			bytes += 2*len(receipt.Key) + len(receipt.Data)
		}
		// Both input and output remain hot with unchanged work-index membership.
		command := row.MotionCommand(w.worldBounds, batch.step)
		if !w.accepts(row, batch.cutoff, batch.step) || command.Kind != entity.Move {
			return nil, ErrMotionRecord
		}
		result, data, err := advanceMotion(row, command)
		if err != nil {
			return nil, err
		}
		check := w.store.recordCheck(captured)
		checks = append(checks, check)
		writes = append(writes, authoritykv.Write{Key: check.Key, Data: data})
		newest = max(newest, check.Revision)
		bytes += 2*len(check.Key) + len(data)
		if len(checks) > maxMotionOperationsPerList || len(writes) > maxMotionOperationsPerList || bytes > maxMotionBytes {
			return nil, ErrMotionLimit
		}
		results[i] = result
	}

	applied, revision, err := backend.TransactRevision(ctx, checks, writes)
	switch {
	case err != nil:
		if applied || revision != 0 {
			return nil, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		return nil, guardedMotionLimit(err)
	case !applied && revision == 0:
		failure := w.failedCompare(ctx)
		if errors.Is(failure, ErrFenced) || errors.Is(failure, ErrConflict) {
			return nil, failure
		}
		return nil, errors.Join(ErrConflict, failure)
	case !applied || revision <= newest:
		return nil, authoritykv.ErrResultUnknown
	}
	for i, row := range results {
		results[i] = copyMotionRecord(row)
		results[i].Revision = revision
	}
	return results, nil
}

func (w *MotionWriter) planGuardedMotion(ctx context.Context, reads *exactRead, captured Record,
	guard GuardedMotionCommand,
) (Record, authoritykv.Write, error) {
	id := captured.Authority.Entity
	recordKey := w.store.recordKey(id)
	receiptKey := w.store.receiptKey(id, guard.Key.ID)
	// A missing proven receipt and an unread receipt are different facts.
	if _, known := reads.values[receiptKey]; !known {
		return Record{}, authoritykv.Write{}, ErrMotionRecord
	}
	if value, known := reads.values[recordKey]; !known || value.Revision == 0 {
		return Record{}, authoritykv.Write{}, ErrConflict
	}
	plan, replayed, err := w.store.planVelocity(ctx, reads, memberIdentity(w.member), w.member.Cell, nil,
		guard.Key, guard.Command, &guard.Condition)
	if err != nil {
		return Record{}, authoritykv.Write{}, err
	}
	if replayed {
		return Record{}, authoritykv.Write{}, ErrGuardedMotionReplay
	}
	if plan.record.Revision != captured.Revision {
		return Record{}, authoritykv.Write{}, ErrConflict
	}
	if plan.record.Authority != captured.Authority || plan.record.Fencing != captured.Fencing {
		return Record{}, authoritykv.Write{}, ErrFenced
	}
	// The scalar plan computes the receipt from the logical command state,
	// before the separate movement increments the public and private versions.
	return plan.record, plan.writes[0], nil
}

func guardedMotionLimit(err error) error {
	if !errors.Is(err, authoritykv.ErrResultUnknown) &&
		(errors.Is(err, authoritykv.ErrTransactionLimit) || errors.Is(err, authoritykv.ErrReadLimit)) {
		return errors.Join(ErrMotionLimit, err)
	}
	return err
}
