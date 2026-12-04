package authority

import (
	"context"
	"errors"
	"strings"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// TickHandoffBatch identifies a cohort sampled by a fixed-step worker. The
// target and geometry are hints and must match the committed topology.
type TickHandoffBatch struct {
	TargetNode      foundation.NodeID
	TargetCell      foundation.CellID
	GeometryVersion uint64
	Cutoff          time.Time
	Step            time.Duration
	TargetCommit    bool
	Moves           []HandoffRef
}

// TickHandoffPreparation identifies the requested moves selected for a CAS,
// or moves requiring reconciliation because an attempt may have applied.
// Included contains indices into the input Moves in the same order.
type TickHandoffPreparation struct {
	Target   mesh.Member
	Included []int
	// Revision authorizes target finalization of the entire delegated cohort.
	// Partial or ambiguously committed preparation has no delegation proof.
	Revision int64
	commit   *tickHandoffCommitProof
}

// BeginTickHandoffBatch calculates and freezes a pure motion batch from one
// linearizable read and one transaction. The persisted snapshot is ready for
// transfer, but the source owns the record until the target acknowledges it
// durably and the authority CAS commits. A known failure returns no selected
// moves. A potentially applied batch returns the original request indices.
func (s *Store) BeginTickHandoffBatch(ctx context.Context, actor mesh.Identity, request TickHandoffBatch) (TickHandoffPreparation, error) {
	var result TickHandoffPreparation
	count := len(request.Moves)
	if count == 0 || count > MaxHandoffBatch {
		return result, ErrHandoffBatchLimit
	}
	if !validIdentity(actor) {
		return result, ErrFenced
	}
	if !validName(string(request.TargetNode)) || request.TargetNode == actor.Node ||
		!validName(string(request.TargetCell)) || request.GeometryVersion == 0 ||
		request.Cutoff.IsZero() || request.Step <= 0 {
		return result, ErrConflict
	}
	keys := make([]string, 0, 3+2*count)
	keys = append(keys, s.topologyKey(), s.memberKey(actor.Node), s.memberKey(request.TargetNode))
	seen := make(map[foundation.EntityID]struct{}, count)
	for _, move := range request.Moves {
		if move.Entity == 0 || !validName(move.ID) || strings.HasPrefix(move.ID, offloadMigrationPrefix) {
			return result, ErrConflict
		}
		if _, duplicate := seen[move.Entity]; duplicate {
			return result, ErrConflict
		}
		seen[move.Entity] = struct{}{}
		keys = append(keys, s.recordKey(move.Entity), s.migrationKey(move.Entity, move.ID))
	}
	reads, err := s.readHandoffBatch(ctx, keys...)
	if err != nil {
		return result, err
	}

	// A request contains a step, so replaying it from a newer position may
	// advance twice. Resolve any previously used ID before replanning.
	for _, move := range request.Moves {
		_, found, err := reads.get(ctx, s.migrationKey(move.Entity, move.ID))
		if err != nil {
			return result, err
		}
		if found {
			return tickHandoffReplay(count)
		}
	}
	captured := make([]Record, count)
	for i, move := range request.Moves {
		current, err := s.recordAt(ctx, reads.get, move.Entity)
		if err != nil {
			return result, err
		}
		if current.Migration != nil && current.Migration.ID == move.ID {
			return tickHandoffReplay(count)
		}
		captured[i] = current
	}

	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return result, err
	}
	if topology.StickyOwnership {
		return result, ErrStickyOffloadRequired
	}
	if topology.revision == 0 || topology.EffectiveGeometryVersion() != request.GeometryVersion {
		return result, ErrConflict
	}
	if topology.admission != nil {
		return result, ErrFrozen
	}
	source, sourceCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return result, asFenced(err)
	}
	target, targetValue, err := s.readMemberValue(ctx, reads.get, request.TargetNode)
	if err != nil {
		return result, asFenced(err)
	}
	if targetValue.Revision == 0 {
		return result, asFenced(ErrNoMember)
	}
	if target.Cell != request.TargetCell {
		return result, ErrConflict
	}
	targetCheck := authoritykv.Check{Key: s.memberKey(target.Node), Revision: targetValue.Revision}
	plan := s.newBeginBatchPlan(count, sourceCheck, targetCheck, topology)
	result.Target = target
	result.Included = make([]int, 0, count)
	records := make([]Record, 0, count)
	changed := make([]int, 0, count)
	startedAt := time.Now().UTC()
	for i, current := range captured {
		if current.Authority != assign(current.Authority.Entity, current.Authority.Epoch, source) ||
			!current.BeforeMotion(request.Cutoff) {
			continue
		}
		command := current.ConstrainedMotionCommand(topology.Bounds, request.Step, topology.motion)
		if command.Kind != entity.Move || command.Vector == current.State.Position ||
			!topology.allows(source.Node, source.Cell, current.State.Position) ||
			!topology.allows(target.Node, target.Cell, command.Vector) {
			continue
		}
		destination := current.State
		if err := destination.ApplyKinematics(command); err != nil {
			return TickHandoffPreparation{}, err
		}
		move := Migration{
			ID: request.Moves[i].ID, Target: memberIdentity(target), TargetCell: target.Cell,
			GeometryVersion: topology.EffectiveGeometryVersion(), Destination: destination,
		}
		if request.TargetCommit {
			move.TickFinalizeMembers = count
		}
		// The same CAS freezes source writes and publishes the sealed
		// snapshot. A target may record Ready only in a later fenced CAS.
		prepared, err := s.appendBatchPreparation(ctx, reads.get, &plan, current, actor, move, Transferring, startedAt)
		if err != nil {
			return TickHandoffPreparation{}, err
		}
		result.Included = append(result.Included, i)
		changed = append(changed, len(records))
		records = append(records, prepared)
	}
	if len(result.Included) == 0 {
		return TickHandoffPreparation{}, ErrHandoffBatchLimit
	}
	sealed, err := s.writeHandoffBatch(ctx, actor, Transferring, plan.checks, plan.writes, records, nil, changed, nil)
	if err != nil {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			return result, err
		}
		return TickHandoffPreparation{}, err
	}
	if request.TargetCommit && len(sealed) == count {
		result.Revision = sealed[0].Revision
	}
	// The target changes only the stage of the canonical record before the
	// Commit. Reuse the Prepare sizes to avoid retaining an oversized proof.
	readyBytes := plan.recordBytes + len(sealed)*(len(TargetReady)-len(Transferring))
	if _, ok := s.kv.(authoritykv.ValueRevisionStore); ok && readyBytes <= maxReadyCompareBytes {
		result.commit = &tickHandoffCommitProof{
			store: s, source: actor, target: memberIdentity(target), topology: topology,
			sourceMember: reads.values[sourceCheck.Key], targetMember: targetValue, sealed: sealed,
		}
	}
	return result, nil
}

func tickHandoffReplay(count int) (TickHandoffPreparation, error) {
	// Leave every original move on the reconciliation path. Some indices
	// can describe unselected rows from the lost response's input.
	result := TickHandoffPreparation{Included: make([]int, count)}
	for i := range result.Included {
		result.Included[i] = i
	}
	return result, authoritykv.ErrResultUnknown
}
