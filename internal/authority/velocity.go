package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

// ErrStaleRoute reports that a routed command no longer addresses a live owner.
var ErrStaleRoute = errors.New("command routing authority is stale")

// CommitVelocity applies a receipt-bearing velocity command using the current
// state read under the supplied route. A retry with the same receipt takes
// precedence over route and version checks.
func (s *Store) CommitVelocity(ctx context.Context, actor mesh.Identity, expected Record, key CommandKey, command entity.Command) (Record, bool, error) {
	return s.commitVelocity(ctx, actor, expected.Authority.Cell, &expected, key, command, nil)
}

// CommitLocalVelocity resolves and commits an ingress command for a local
// candidate. The canonical record and member determine whether the caller
// owns it. An existing receipt still takes precedence over route checks.
func (s *Store) CommitLocalVelocity(ctx context.Context, actor mesh.Identity, cell foundation.CellID, key CommandKey, command entity.Command) (Record, bool, error) {
	return s.commitVelocity(ctx, actor, cell, nil, key, command, nil)
}

// CommitGuardedLocalVelocity evaluates a trusted profile's admission from the
// same record as the write. The profile's condition precedes command replay.
func (s *Store) CommitGuardedLocalVelocity(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	key CommandKey, command entity.Command, condition entity.PublicUintCondition,
) (Record, bool, error) {
	if err := condition.Validate(); err != nil {
		return Record{}, false, err
	}
	return s.commitVelocity(ctx, actor, cell, nil, key, command, &condition)
}

func (s *Store) commitVelocity(ctx context.Context, actor mesh.Identity, cell foundation.CellID, expected *Record,
	key CommandKey, command entity.Command, condition *entity.PublicUintCondition,
) (Record, bool, error) {
	key, err := validateVelocityCommand(key, command)
	if err != nil {
		return Record{}, false, err
	}
	id := command.Target
	keys := []string{s.recordKey(id), s.receiptKey(id, key.ID), s.topologyKey()}
	if validIdentity(actor) {
		keys = append(keys, s.memberKey(actor.Node))
	}
	for range 3 {
		if err := ctx.Err(); err != nil {
			return Record{}, false, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, keys...); err != nil {
			return Record{}, false, err
		}
		plan, replayed, err := s.planVelocity(ctx, &reads, actor, cell, expected, key, command, condition)
		if err != nil || replayed {
			return plan.record, replayed, err
		}
		next, applied, err := s.writeRecordAtRevision(ctx, plan.record, plan.before, plan.checks, plan.writes)
		if err != nil || applied {
			return next, false, err
		}
	}
	return Record{}, false, ErrConflict
}

func validateVelocityCommand(key CommandKey, command entity.Command) (CommandKey, error) {
	if command.Kind != entity.SetVelocity || command.Validate() != nil {
		return CommandKey{}, entity.ErrInvalid
	}
	key, valid := canonicalKey(key)
	if !valid {
		return CommandKey{}, ErrConflict
	}
	return key, nil
}

func (s *Store) planVelocity(ctx context.Context, reads *exactRead, actor mesh.Identity, cell foundation.CellID,
	expected *Record, key CommandKey, command entity.Command, condition *entity.PublicUintCondition,
) (resolvedCommit, bool, error) {
	id := command.Target
	current, receipt, replayed, err := s.resolveCommandAt(ctx, reads, id, key, condition)
	if err != nil {
		return resolvedCommit{record: current}, replayed, err
	}
	// Local ingress combines routing and committing. Keep the same
	// topology admission check that precedes a separately resolved route.
	if condition == nil && (replayed || expected == nil) {
		if err := s.checkActiveRecord(ctx, reads.get, current); err != nil {
			return resolvedCommit{}, false, err
		}
	}
	if replayed {
		return resolvedCommit{record: current}, true, nil
	}
	if current.Deleted || identity(current.Authority) != actor || current.Authority.Cell != cell {
		return resolvedCommit{}, false, ErrStaleRoute
	}
	// Peer routes also carry an expected entity fence. The peer endpoint
	// is transport metadata.
	if expected != nil && (identity(expected.Authority) != actor || id != expected.Authority.Entity ||
		current.Authority.Epoch != expected.Authority.Epoch || current.Fencing != expected.Fencing) {
		return resolvedCommit{}, false, ErrStaleRoute
	}
	state := current.State
	if err := state.ApplyKinematics(command); err != nil {
		return resolvedCommit{}, false, err
	}
	if len(state.Components) == 0 {
		state.Components = nil
	}
	memberCheck, err := s.ownerCheck(ctx, reads.get, actor, current, current)
	if err != nil {
		return resolvedCommit{}, false, err
	}
	change := Update{State: state, Timers: current.Timers, Key: &key, Effect: &command}
	plan, err := s.planResolved(ctx, reads.get, current, memberCheck, change, receipt)
	return plan, false, err
}
