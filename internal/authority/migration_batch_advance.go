package authority

import (
	"context"
	"encoding/json"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

// HandoffRef identifies a migration in the authority record for one entity.
type HandoffRef struct {
	Entity foundation.EntityID
	ID     string
}

// ConfirmHandoffBatch returns the target's current records for a committed
// motion cohort, in the order of entries. All owners and fences are proved
// by one linearizable read. Confirmation does not advance the durable stage.
func (s *Store) ConfirmHandoffBatch(ctx context.Context, target, source mesh.Identity, entries []HandoffRef) ([]Record, error) {
	records, _, err := s.confirmHandoffBatch(ctx, target, source, entries, false)
	return records, err
}

// ConfirmFinalizedTickHandoffBatch authorizes target publication from current
// committed ownership. A frozen layout must wait for an ordinary work snapshot.
func (s *Store) ConfirmFinalizedTickHandoffBatch(ctx context.Context, target, source mesh.Identity, entries []HandoffRef) ([]Record, error) {
	records, _, err := s.ConfirmFinalizedTickHandoffProjection(ctx, target, source, entries)
	return records, err
}

// ConfirmFinalizedTickHandoffProjection returns current committed ownership
// and the topology fence from the same linearizable observation. Both cells
// must be unfrozen. A failed confirmation returns no rows or topology proof.
func (s *Store) ConfirmFinalizedTickHandoffProjection(ctx context.Context, target, source mesh.Identity, entries []HandoffRef) ([]Record, TopologyState, error) {
	return s.confirmHandoffBatch(ctx, target, source, entries, true)
}

func (s *Store) confirmHandoffBatch(ctx context.Context, target, source mesh.Identity, entries []HandoffRef, requireUnfrozen bool) ([]Record, TopologyState, error) {
	batch, err := s.observeHandoffBatch(ctx, target, source, target, entries, false)
	if err != nil {
		return nil, TopologyState{}, err
	}
	for _, current := range batch.records {
		m := current.Migration
		if requireUnfrozen && (batch.topology.frozen(m.SourceCell) || batch.topology.frozen(m.TargetCell)) {
			return nil, TopologyState{}, ErrFrozen
		}
		if err := batch.validateCommitted(current); err != nil {
			return nil, TopologyState{}, err
		}
	}
	return batch.records, batch.topology.state(), nil
}

// AdvanceBatch advances one stage for a homogeneous set of receipt-free
// motion migrations. Every entry is validated from the same linearizable read.
// A known comparison failure applies no writes. An unknown commit result
// requires the caller to reconcile the original migration IDs.
func (s *Store) AdvanceBatch(ctx context.Context, actor, source, target mesh.Identity, entries []HandoffRef, next Stage) ([]Record, error) {
	return s.advanceHandoffBatch(ctx, actor, source, target, entries, next, true)
}

// MarkHandoffBatchReady durably records peer readiness without returning rows.
// It validates and writes the same transaction as AdvanceBatch at TargetReady.
func (s *Store) MarkHandoffBatchReady(ctx context.Context, target, source mesh.Identity, entries []HandoffRef) error {
	_, err := s.advanceHandoffBatch(ctx, target, source, target, entries, TargetReady, false)
	return err
}

func (s *Store) advanceHandoffBatch(ctx context.Context, actor, source, target mesh.Identity, entries []HandoffRef, next Stage, returnRecords bool) ([]Record, error) {
	if len(entries) == 0 || len(entries) > MaxHandoffBatch {
		return nil, ErrHandoffBatchLimit
	}
	switch next {
	case Frozen, Transferring, TargetReady, Committing, Committed, Forwarding:
	default:
		return nil, ErrConflict
	}
	if !validIdentity(source) || !validIdentity(target) || source.Node == target.Node {
		return nil, ErrConflict
	}
	if !mayAdvance(actor, Migration{Source: source, Target: target}, next) {
		return nil, ErrFenced
	}
	batch, err := s.observeHandoffBatch(ctx, actor, source, target, entries, false)
	if err != nil {
		return nil, err
	}
	changed := make([]int, 0, len(entries))
	checks := []authoritykv.Check{batch.memberCheck, s.topologyCheck(batch.topology)}
	var writes []authoritykv.Write
	var mutations []runtimeevents.Event
	captureChanges := next == Committed && s.lifecycle.Load() != nil
	for i, current := range batch.records {
		plan, err := s.planAdvance(ctx, batch.reads, actor, current, next, batch.topology)
		if err != nil {
			return nil, err
		}
		batch.records[i] = plan.record
		if len(plan.checks) == 0 {
			// Preserve the observation when other records advance at the
			// transaction boundary, even if this record needs no write.
			checks = append(checks, s.recordCheck(current))
			continue
		}
		data, err := json.Marshal(plan.record)
		if err != nil {
			return nil, err
		}
		checks = append(checks, plan.checks...)
		writes = append(writes, plan.writes...)
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, plan.before, plan.record)
		if err != nil {
			return nil, err
		}
		writes = append(writes, authoritykv.Write{Key: s.recordKey(current.Authority.Entity), Data: data})
		changed = append(changed, i)
		if captureChanges {
			mutations = collectHandoffChanges(mutations, len(entries), actor, current, plan.record, batch.topology)
		}
	}
	// The peer Ready path already validated the canonical records and only
	// changes their migration stage. With no rows to return, it does not
	// need to reconstruct normalized result snapshots from the write bytes.
	if !returnRecords {
		return s.writeHandoffBatch(ctx, actor, next, checks, writes, nil, batch.records, changed, mutations)
	}
	return s.writeHandoffBatch(ctx, actor, next, checks, writes, batch.records, nil, changed, mutations)
}

type handoffBatchObservation struct {
	reads       *exactRead
	member      mesh.Member
	memberCheck authoritykv.Check
	topology    topologySnapshot
	records     []Record
}

func (batch handoffBatchObservation) validateCommitted(current Record) error {
	m := current.Migration
	if (m.Stage != Committed && m.Stage != Forwarding) || !batch.topology.allowsMigration(current, *m) {
		return ErrConflict
	}
	if current.Authority != assign(current.Authority.Entity, m.TargetEpoch, batch.member) ||
		m.TargetFencing == "" || current.Fencing != m.TargetFencing {
		return ErrFenced
	}
	return nil
}

func (s *Store) observeHandoffBatch(ctx context.Context, actor, source, target mesh.Identity, entries []HandoffRef, withStamps bool) (handoffBatchObservation, error) {
	if len(entries) == 0 || len(entries) > MaxHandoffBatch {
		return handoffBatchObservation{}, ErrHandoffBatchLimit
	}
	if !validIdentity(source) || !validIdentity(target) || source.Node == target.Node {
		return handoffBatchObservation{}, ErrConflict
	}
	keys := []string{s.topologyKey(), s.memberKey(source.Node), s.memberKey(target.Node)}
	seen := make(map[foundation.EntityID]struct{}, len(entries))
	for _, entry := range entries {
		if entry.Entity == 0 || !validName(entry.ID) {
			return handoffBatchObservation{}, ErrConflict
		}
		if _, duplicate := seen[entry.Entity]; duplicate {
			return handoffBatchObservation{}, ErrConflict
		}
		seen[entry.Entity] = struct{}{}
		keys = append(keys, s.recordKey(entry.Entity))
		if withStamps {
			keys = append(keys, s.migrationKey(entry.Entity, entry.ID))
		}
	}
	reads, err := s.readHandoffBatch(ctx, keys...)
	if err != nil {
		return handoffBatchObservation{}, err
	}
	member, memberCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return handoffBatchObservation{}, asFenced(err)
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return handoffBatchObservation{}, err
	}
	if topology.revision == 0 {
		return handoffBatchObservation{}, ErrConflict
	}
	if topology.stickyGeometry {
		return handoffBatchObservation{}, ErrStickyOffloadRequired
	}

	records := make([]Record, len(entries))
	var group *Migration
	for i, entry := range entries {
		current, err := s.recordAt(ctx, reads.get, entry.Entity)
		if err != nil {
			return handoffBatchObservation{}, err
		}
		m := current.Migration
		if current.Deleted || m == nil || m.ID != entry.ID || m.Source != source || m.Target != target ||
			m.Key != nil || m.Effect != nil || m.Stage == Recovering ||
			phase(m.Stage) < phase(Preparing) || phase(m.Stage) > phase(Forwarding) ||
			m.GeometryVersion != topology.EffectiveGeometryVersion() || m.SourceEpoch == 0 || m.TargetEpoch == 0 ||
			m.TargetEpoch != m.SourceEpoch+1 || m.SourceFencing == "" || !validSnapshot(entry.Entity, m.Destination) {
			return handoffBatchObservation{}, ErrConflict
		}
		if inProgress(m) && (current.State.Kind != m.Destination.Kind ||
			!singleMotionStep(current.State, m.Destination) || !sameTimers(current.Timers, m.Timers)) {
			return handoffBatchObservation{}, ErrConflict
		}
		if (actor == target && member.Cell != m.TargetCell) || (actor == source && member.Cell != m.SourceCell) {
			return handoffBatchObservation{}, ErrFenced
		}
		if group == nil {
			group = m
		} else if m.SourceCell != group.SourceCell || m.TargetCell != group.TargetCell || m.GeometryVersion != group.GeometryVersion {
			return handoffBatchObservation{}, ErrConflict
		}
		records[i] = current
	}
	return handoffBatchObservation{
		reads: reads, member: member, memberCheck: memberCheck, topology: topology, records: records,
	}, nil
}
