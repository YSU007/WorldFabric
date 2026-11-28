package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrMotionVelocityProof   = errors.New("no usable acknowledged motion proof for velocity input")
	ErrMotionVelocityCompare = errors.New("acknowledged motion proof no longer matches authority")
)

// MotionVelocityProof contains the full canonical write bytes from a
// positively acknowledged motion transaction. Its contents are private to
// the owning store. A caller must still fence every input write.
type MotionVelocityProof struct {
	writer *MotionWriter
	row    authoritykv.Value
}

func (p MotionVelocityProof) ByteSize() int { return len(p.row.Key) + len(p.row.Data) }

// CommitGuardedVelocityFromMotionProof attempts one guarded velocity CAS under
// the caller's normal motion barrier. A proof miss or a failed comparison
// permits a fresh ordinary read. No rejection or receipt replay is decided
// from the proof, and ambiguous results never permit fallback.
func (s *Store) CommitGuardedVelocityFromMotionProof(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	key CommandKey, command entity.Command, condition entity.PublicUintCondition, proof MotionVelocityProof,
) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	w := proof.writer
	if w == nil || w.store != s || memberIdentity(w.member) != actor || w.member.Cell != cell ||
		proof.row.Key != s.recordKey(command.Target) || command.Kind != entity.SetVelocity ||
		command.Validate() != nil || condition.Validate() != nil {
		return Record{}, ErrMotionVelocityProof
	}
	key, valid := canonicalKey(key)
	if !valid {
		return Record{}, ErrMotionVelocityProof
	}
	current, err := decodeRecord(proof.row)
	if err != nil || current.Deleted || current.Authority.Entity != command.Target ||
		identity(current.Authority) != actor || current.Authority.Cell != cell ||
		len(current.Timers) != 0 || inProgress(current.Migration) ||
		w.topology.frozen(cell) || !w.topology.allows(actor.Node, cell, current.State.Position) ||
		condition.Check(current.State) != nil {
		return Record{}, ErrMotionVelocityProof
	}
	state := current.State
	if err := state.ApplyKinematics(command); err != nil {
		return Record{}, ErrMotionVelocityProof
	}
	if len(state.Components) == 0 {
		state.Components = nil
	}
	change := Update{State: state, Timers: current.Timers, Key: &key, Effect: &command}
	if err := validateResolvedUpdate(current, change); err != nil {
		return Record{}, ErrMotionVelocityProof
	}
	receipt := authoritykv.Write{Key: s.receiptKey(command.Target, key.ID)}
	next, applied, err := s.commitResolvedAtTopology(ctx, current, w.memberCheck, change, receipt, w.topology)
	if err != nil {
		return Record{}, err
	}
	if !applied {
		return Record{}, ErrMotionVelocityCompare
	}
	return next, nil
}
