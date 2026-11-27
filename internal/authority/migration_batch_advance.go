package authority

import (
	"context"
	"encoding/json"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// HandoffRef identifies a migration in the authority record for one entity.
type HandoffRef struct {
	Entity foundation.EntityID
	ID     string
}

// AdvanceBatch advances one stage for a homogeneous set of receipt-free
// motion migrations. Every entry is validated from the same linearizable read.
// A known comparison failure applies no writes. An unknown commit result
// requires the caller to reconcile the original migration IDs.
func (s *Store) AdvanceBatch(ctx context.Context, actor, source, target mesh.Identity, entries []HandoffRef, next Stage) ([]Record, error) {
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

	keys := []string{s.topologyKey(), s.memberKey(source.Node), s.memberKey(target.Node)}
	seen := make(map[foundation.EntityID]struct{}, len(entries))
	for _, entry := range entries {
		if entry.Entity == 0 || !validName(entry.ID) {
			return nil, ErrConflict
		}
		if _, duplicate := seen[entry.Entity]; duplicate {
			return nil, ErrConflict
		}
		seen[entry.Entity] = struct{}{}
		keys = append(keys, s.recordKey(entry.Entity))
	}
	reads, err := s.readHandoffBatch(ctx, keys...)
	if err != nil {
		return nil, err
	}
	member, actorCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return nil, asFenced(err)
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return nil, err
	}
	if topology.revision == 0 {
		return nil, ErrConflict
	}

	records := make([]Record, len(entries))
	changed := make([]int, 0, len(entries))
	checks := []authoritykv.Check{actorCheck, s.topologyCheck(topology)}
	var writes []authoritykv.Write
	var group *Migration
	for i, entry := range entries {
		current, err := s.recordAt(ctx, reads.get, entry.Entity)
		if err != nil {
			return nil, err
		}
		m := current.Migration
		if current.Deleted || m == nil || m.ID != entry.ID || m.Source != source || m.Target != target ||
			m.Key != nil || m.Effect != nil || m.Stage == Recovering ||
			phase(m.Stage) < phase(Preparing) || phase(m.Stage) > phase(Forwarding) ||
			m.GeometryVersion != topology.Version || m.SourceEpoch == 0 || m.TargetEpoch == 0 ||
			m.TargetEpoch != m.SourceEpoch+1 || m.SourceFencing == "" || !validSnapshot(entry.Entity, m.Destination) {
			return nil, ErrConflict
		}
		if inProgress(m) && (current.State.Kind != m.Destination.Kind ||
			!singleMotionStep(current.State, m.Destination) || !sameTimers(current.Timers, m.Timers)) {
			return nil, ErrConflict
		}
		if (actor == target && member.Cell != m.TargetCell) || (actor == source && member.Cell != m.SourceCell) {
			return nil, ErrFenced
		}
		if group == nil {
			group = m
		} else if m.SourceCell != group.SourceCell || m.TargetCell != group.TargetCell || m.GeometryVersion != group.GeometryVersion {
			return nil, ErrConflict
		}

		plan, err := s.planAdvance(ctx, reads, actor, current, next, topology)
		if err != nil {
			return nil, err
		}
		records[i] = plan.record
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
		writes = s.workUpdates(writes, plan.before, plan.record)
		writes = append(writes, authoritykv.Write{Key: s.recordKey(entry.Entity), Data: data})
		changed = append(changed, i)
	}
	if len(changed) == 0 {
		return records, nil
	}
	return s.writeHandoffBatch(ctx, checks, writes, records, changed)
}
