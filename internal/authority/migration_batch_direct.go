package authority

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// CommitDirectTickHandoffBatch admits a pure fixed step from exact source
// records and atomically installs the target owner. The source can write
// until that CAS. A competing write invalidates the entire cohort.
func (s *Store) CommitDirectTickHandoffBatch(ctx context.Context, target mesh.Identity, request mesh.DirectMotionBatchNotice) error {
	count := len(request.Moves)
	if count == 0 || count > MaxHandoffBatch {
		return ErrHandoffBatchLimit
	}
	if target != request.Target || !validIdentity(target) || !validIdentity(request.Source) ||
		target.Node == request.Source.Node || request.TopologyRevision <= 0 || request.GeometryVersion == 0 ||
		request.Cutoff.IsZero() || request.Step <= 0 {
		return ErrConflict
	}
	keys := make([]string, 0, 3+2*count)
	stamps := make([]string, 0, count)
	keys = append(keys, s.topologyKey(), s.memberKey(request.Source.Node), s.memberKey(target.Node))
	seen := make(map[foundation.EntityID]struct{}, count)
	for _, move := range request.Moves {
		if move.Entity == 0 || !validName(move.MigrationID) || move.Revision <= 0 || move.Epoch == 0 ||
			move.Epoch == math.MaxUint64 || move.Version == 0 || !validName(move.Fence) {
			return ErrConflict
		}
		if _, duplicate := seen[move.Entity]; duplicate {
			return ErrConflict
		}
		seen[move.Entity] = struct{}{}
		keys = append(keys, s.recordKey(move.Entity))
		stamps = append(stamps, s.migrationKey(move.Entity, move.MigrationID))
	}
	reads, err := s.readHandoffBatch(ctx, append(keys, stamps...)...)
	if err != nil {
		return err
	}
	// An original ID may already have finished and disappeared from the
	// canonical row. Resolve it by storage evidence, even if membership or
	// topology has since changed.
	if err := rejectOriginalMotionOutcome(ctx, reads, stamps); err != nil {
		return err
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return err
	}
	if topology.revision != request.TopologyRevision || topology.EffectiveGeometryVersion() != request.GeometryVersion {
		return ErrConflict
	}
	if topology.admission != nil {
		return ErrFrozen
	}
	sourceMember, _, err := s.readCurrentMember(ctx, reads.get, request.Source)
	if err != nil {
		return asFenced(err)
	}
	targetMember, _, err := s.readCurrentMember(ctx, reads.get, target)
	if err != nil {
		return asFenced(err)
	}
	checks := make([]authoritykv.Check, 0, 5*count)
	writes := make([]authoritykv.Write, 0, 1+4*count)
	// Invalidate any optimistic topology scan that began before the move.
	writes = append(writes, authoritykv.Write{Key: s.migrationBarrierKey(), Data: []byte{1}})
	changed := make([]int, 0, count)
	for i, expected := range request.Moves {
		current, err := s.recordAt(ctx, reads.get, expected.Entity)
		if err != nil {
			return err
		}
		if current.Authority != assign(expected.Entity, expected.Epoch, sourceMember) || current.Fencing != expected.Fence {
			return ErrFenced
		}
		if current.Revision != expected.Revision || current.State.Version != expected.Version ||
			!current.BeforeMotion(request.Cutoff) {
			return ErrConflict
		}
		command := current.MotionCommand(topology.Bounds, request.Step)
		if command.Kind != entity.Move || command.Vector == current.State.Position ||
			!topology.allows(sourceMember.Node, sourceMember.Cell, current.State.Position) ||
			!topology.allows(targetMember.Node, targetMember.Cell, command.Vector) {
			return ErrConflict
		}
		destination := current.State
		if err := destination.ApplyKinematics(command); err != nil {
			return err
		}
		before := workTargets(current)
		move := Migration{
			ID: expected.MigrationID, Target: target, TargetCell: targetMember.Cell,
			GeometryVersion: request.GeometryVersion, Destination: destination,
		}
		timers, err := migrationTimers(current, move)
		if err != nil {
			return err
		}
		move = preparingMigration(current, request.Source, move, timers, request.Cutoff.UTC())
		// Ready is a decision by the live destination in this transaction.
		// Only the final owner and its immutable outcome become durable.
		move.Stage = TargetReady
		current.Migration = &move
		plan, err := s.planAdvance(ctx, reads, target, current, Committed, topology)
		if err != nil {
			return err
		}
		data, err := json.Marshal(plan.record)
		if err != nil {
			return err
		}
		checks = append(checks, plan.checks...)
		checks = append(checks, authoritykv.Check{Key: stamps[i]})
		writes = append(writes, plan.writes...)
		writes = s.workUpdates(writes, before, plan.record)
		writes = append(writes, authoritykv.Write{Key: s.recordKey(expected.Entity), Data: data})
		changed = append(changed, i)
	}
	_, err = s.writeHandoffBatchWithValues(ctx, checks, nil, writes, nil, changed)
	if !errors.Is(err, errHandoffCompareFailed) {
		return err
	}
	// A concurrent delivery may have won this CAS. Check the immutable
	// outcomes before telling the source that it may use the legacy path.
	reads, err = s.readHandoffBatch(ctx, stamps...)
	if err != nil {
		return err
	}
	if err := rejectOriginalMotionOutcome(ctx, reads, stamps); err != nil {
		return err
	}
	return ErrConflict
}

func rejectOriginalMotionOutcome(ctx context.Context, reads *exactRead, stamps []string) error {
	for _, stamp := range stamps {
		if _, found, err := reads.get(ctx, stamp); err != nil {
			return err
		} else if found {
			return authoritykv.ErrResultUnknown
		}
	}
	return nil
}
