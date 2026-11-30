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

// MotionVelocityProof contains the canonical state and physical write fences
// from a positively acknowledged motion transaction. Only the owning store
// can consume it. A caller must still fence every input write.
type MotionVelocityProof struct {
	writer  *MotionWriter
	row     authoritykv.Value
	compact *motionRecordValue
}

func (p MotionVelocityProof) ByteSize() int {
	if p.compact == nil {
		return len(p.row.Key) + len(p.row.Data)
	}
	record := p.compact.effective
	size := 512 + len(p.compact.base.Key) + len(p.compact.page.check.Key) +
		len(record.State.Kind) + len(record.Authority.Endpoint)
	for key, component := range record.State.Components {
		size += 64 + len(key) + len(component.Data)
	}
	return size
}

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
		command.Kind != entity.SetVelocity ||
		command.Validate() != nil || condition.Validate() != nil {
		return Record{}, ErrMotionVelocityProof
	}
	key, valid := canonicalKey(key)
	if !valid {
		return Record{}, ErrMotionVelocityProof
	}
	var current Record
	if proof.compact != nil {
		if s.motionPages == nil || proof.compact.base.Key != s.motionPages.physicalRecordKey(s.recordKey(command.Target)) {
			return Record{}, ErrMotionVelocityProof
		}
		current = proof.compact.effective
	} else {
		if s.motionPages != nil || proof.row.Key != s.recordKey(command.Target) {
			return Record{}, ErrMotionVelocityProof
		}
		var err error
		current, err = decodeRecord(proof.row)
		if err != nil {
			return Record{}, ErrMotionVelocityProof
		}
	}
	if current.Deleted || current.Authority.Entity != command.Target ||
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
	next, applied, err := s.commitResolvedWithRecordProof(ctx, current, w.memberCheck, change, receipt, w.topology, proof.compact)
	if err != nil {
		return Record{}, err
	}
	if !applied {
		return Record{}, ErrMotionVelocityCompare
	}
	return next, nil
}
