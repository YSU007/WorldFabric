package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// MaxGuardedVelocityBatch bounds one guarded velocity read and write window.
const MaxGuardedVelocityBatch = 8

const maxGuardedVelocityBatchBytes = 768 << 10

var (
	// ErrGuardedVelocityBatchLimit means a batch was unsupported or too large
	// and its transaction did not apply.
	ErrGuardedVelocityBatchLimit = errors.New("guarded velocity batch exceeds limits or is unsupported by the authority store")
	// ErrGuardedVelocityBatchDuplicate rejects a group with overlapping entities.
	ErrGuardedVelocityBatchDuplicate = errors.New("guarded velocity batch repeats an entity")
)

type GuardedVelocityBatchOperation struct {
	Key       CommandKey
	Command   entity.Command
	Condition entity.PublicUintCondition
}

type GuardedVelocityBatchResult struct {
	Record   Record
	Replayed bool
	Err      error
}

// CommitGuardedVelocityBatch evaluates distinct entities at one linearizable
// snapshot and atomically writes the accepted commands and their receipts.
// Results follow input order when the outer error is nil. A global error
// produces no results. ErrConflict means the CAS applied nothing.
// An unknown transaction must be reconciled by each original command ID.
//
// This experiment has no production caller. Multiple receipts from one
// commit share a revision, which the revision-only ReplayJournal rejects.
func (s *Store) CommitGuardedVelocityBatch(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	operations []GuardedVelocityBatchOperation,
) ([]GuardedVelocityBatchResult, error) {
	if len(operations) == 0 || len(operations) > MaxGuardedVelocityBatch {
		return nil, ErrGuardedVelocityBatchLimit
	}
	backend, canWrite := s.kv.(authoritykv.RevisionStore)
	_, canRead := s.kv.(authoritykv.ScopedStore)
	if !canWrite || !canRead {
		return nil, ErrGuardedVelocityBatchLimit
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results := make([]GuardedVelocityBatchResult, len(operations))
	keys := make([]string, 0, 2+2*len(operations))
	keys = append(keys, s.topologyKey())
	if validIdentity(actor) {
		keys = append(keys, s.memberKey(actor.Node))
	}
	seen := make(map[foundation.EntityID]struct{}, len(operations))
	var commands [MaxGuardedVelocityBatch]CommandKey
	valid := 0
	for i, operation := range operations {
		id := operation.Command.Target
		if id != 0 {
			if _, duplicated := seen[id]; duplicated {
				return nil, ErrGuardedVelocityBatchDuplicate
			}
			seen[id] = struct{}{}
		}
		err := operation.Condition.Validate()
		if err == nil {
			commands[i], err = validateVelocityCommand(operation.Key, operation.Command)
		}
		if err != nil {
			results[i].Err = err
			continue
		}
		keys = append(keys, s.recordKey(id), s.receiptKey(id, commands[i].ID))
		valid++
	}
	if valid == 0 {
		return results, nil
	}

	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return nil, guardedVelocityBatchLimit(err)
	}
	for _, key := range keys {
		if _, loaded := reads.values[key]; !loaded {
			// A sequential fallback would mix observations across receipts,
			// records and fencing keys.
			return nil, ErrGuardedVelocityBatchLimit
		}
	}

	checks := make([]authoritykv.Check, 0, 2+2*valid)
	writes := make([]authoritykv.Write, 0, 3*valid)
	revisions := make(map[string]int64, cap(checks))
	changed := make([]int, 0, valid)
	bytes := 0
	for i, operation := range operations {
		if results[i].Err != nil {
			continue
		}
		plan, replayed, err := s.planVelocity(ctx, &reads, actor, cell, nil, commands[i], operation.Command, &operation.Condition)
		if err != nil || replayed {
			results[i] = GuardedVelocityBatchResult{Record: plan.record, Replayed: replayed, Err: err}
			continue
		}
		rowWrites, err := s.recordWrites(plan.record, plan.before, plan.writes)
		if err != nil {
			results[i].Err = err
			continue
		}
		for _, check := range plan.checks {
			if saved, present := revisions[check.Key]; present {
				if saved != check.Revision {
					return nil, ErrConflict
				}
				continue
			}
			revisions[check.Key] = check.Revision
			checks = append(checks, check)
			bytes += len(check.Key)
		}
		for _, write := range rowWrites {
			bytes += len(write.Key) + len(write.Data)
		}
		if bytes > maxGuardedVelocityBatchBytes {
			return nil, ErrGuardedVelocityBatchLimit
		}
		row := rowWrites[len(rowWrites)-1]
		record, err := decodeRecord(authoritykv.Value{Key: row.Key, Data: row.Data, Revision: plan.record.Revision})
		if err != nil {
			return nil, err
		}
		results[i].Record = record
		writes = append(writes, rowWrites...)
		changed = append(changed, i)
	}
	if len(changed) == 0 {
		return results, nil
	}

	applied, revision, err := backend.TransactRevision(ctx, checks, writes)
	if err != nil {
		if applied || revision != 0 {
			return nil, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		return nil, guardedVelocityBatchLimit(err)
	}
	if !applied && revision == 0 {
		return nil, ErrConflict
	}
	if !applied || revision <= 0 {
		return nil, authoritykv.ErrResultUnknown
	}
	for _, i := range changed {
		if revision <= results[i].Record.Revision {
			return nil, authoritykv.ErrResultUnknown
		}
		results[i].Record.Revision = revision
	}
	return results, nil
}

func guardedVelocityBatchLimit(err error) error {
	if !errors.Is(err, authoritykv.ErrResultUnknown) && errors.Is(err, authoritykv.ErrTransactionLimit) {
		return errors.Join(ErrGuardedVelocityBatchLimit, err)
	}
	return err
}
