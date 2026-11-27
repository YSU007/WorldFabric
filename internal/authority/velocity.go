package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/protocol/mesh"
)

// ErrStaleRoute reports that a routed command no longer addresses a live owner.
var ErrStaleRoute = errors.New("command routing authority is stale")

// CommitVelocity applies a receipt-bearing velocity command using the current
// state read under the supplied route. A retry with the same receipt takes
// precedence over route and version checks.
func (s *Store) CommitVelocity(ctx context.Context, actor mesh.Identity, expected Record, key CommandKey, command entity.Command) (Record, bool, error) {
	if command.Kind != entity.SetVelocity || command.Validate() != nil {
		return Record{}, false, entity.ErrInvalid
	}
	key, valid := canonicalKey(key)
	if !valid {
		return Record{}, false, ErrConflict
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
		current, receipt, replayed, err := s.resolveCommandAt(ctx, &reads, id, key)
		if err != nil {
			return current, replayed, err
		}
		if replayed {
			if err := s.checkActiveRecord(ctx, reads.get, current); err != nil {
				return Record{}, false, err
			}
			return current, true, nil
		}
		// The route names an incarnation and cell. The endpoint provided by a
		// peer is transport metadata. Membership checks use the canonical row.
		if current.Deleted || identity(current.Authority) != actor || identity(expected.Authority) != actor ||
			current.Authority.Cell != expected.Authority.Cell || id != expected.Authority.Entity ||
			current.Authority.Epoch != expected.Authority.Epoch || current.Fencing != expected.Fencing {
			return Record{}, false, ErrStaleRoute
		}
		state := current.State
		if err := state.ApplyKinematics(command); err != nil {
			return Record{}, false, err
		}
		if len(state.Components) == 0 {
			state.Components = nil
		}
		memberCheck, err := s.ownerCheck(ctx, reads.get, actor, current, current)
		if err != nil {
			return Record{}, false, err
		}
		change := Update{State: state, Timers: current.Timers, Key: &key, Effect: &command}
		next, applied, err := s.commitResolved(ctx, reads.get, current, memberCheck, change, receipt)
		if err != nil || applied {
			return next, false, err
		}
	}
	return Record{}, false, ErrConflict
}
