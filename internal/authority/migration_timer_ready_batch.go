package authority

import (
	"context"
	"encoding/json"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// MarkDueTimerHandoffBatchReady records target readiness for one bounded cohort
// of separately sealed due-timer transfers. It never settles a timer, changes
// ownership, or returns mutable state. Reconcile an unknown result by the
// original migration IDs.
func (s *Store) MarkDueTimerHandoffBatchReady(ctx context.Context, target, source mesh.Identity, entries []HandoffRef) error {
	if len(entries) == 0 || len(entries) > MaxHandoffBatch {
		return ErrHandoffBatchLimit
	}
	if !validIdentity(source) || !validIdentity(target) || source.Node == target.Node {
		return ErrConflict
	}
	keys := []string{s.topologyKey(), s.memberKey(source.Node), s.memberKey(target.Node)}
	seen := make(map[foundation.EntityID]struct{}, len(entries))
	for _, entry := range entries {
		if _, duplicate := seen[entry.Entity]; duplicate || entry.Entity == 0 || !validName(entry.ID) {
			return ErrConflict
		}
		seen[entry.Entity] = struct{}{}
		keys = append(keys, s.recordKey(entry.Entity))
	}
	reads, err := s.readHandoffBatch(ctx, keys...)
	if err != nil {
		return err
	}
	live, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return err
	}
	if live.revision == 0 {
		return ErrConflict
	}
	from, fromCheck, err := s.readCurrentMember(ctx, reads.get, source)
	if err != nil {
		return asFenced(err)
	}
	to, toCheck, err := s.readCurrentMember(ctx, reads.get, target)
	if err != nil {
		return asFenced(err)
	}
	if live.frozen(from.Cell) || live.frozen(to.Cell) {
		return ErrFrozen
	}
	checks := []authoritykv.Check{s.topologyCheck(live), fromCheck, toCheck}
	writes := make([]authoritykv.Write, 0, 2*len(entries))
	changed := make([]int, 0, len(entries))
	for i, entry := range entries {
		current, err := s.recordAt(ctx, reads.get, entry.Entity)
		if err != nil {
			return err
		}
		m := current.Migration
		if !current.ProvesDueTimerTransfer() || m.ID != entry.ID || m.Source != source || m.Target != target ||
			m.SourceCell != from.Cell || m.TargetCell != to.Cell || m.TickFinalizeMembers != 0 ||
			m.SourceEpoch == 0 || m.TargetEpoch == 0 || m.TargetEpoch != m.SourceEpoch+1 ||
			current.Authority != assign(entry.Entity, m.SourceEpoch, from) || current.Fencing != m.SourceFencing ||
			m.TargetFencing != "" || !live.allowsMigration(current, *m) {
			return ErrConflict
		}
		if m.Stage == TargetReady {
			// A no-op row must stay at its exact observed revision if
			// other members of this cohort advance.
			checks = append(checks, s.recordCheck(current))
			continue
		}
		plan, err := s.planAdvance(ctx, reads, target, current, TargetReady, live)
		if err != nil {
			return err
		}
		data, err := json.Marshal(plan.record)
		if err != nil {
			return err
		}
		checks = append(checks, plan.checks...)
		writes = append(writes, plan.writes...)
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, plan.before, plan.record)
		if err != nil {
			return err
		}
		writes = append(writes, authoritykv.Write{Key: s.recordKey(entry.Entity), Data: data})
		changed = append(changed, i)
	}
	_, err = s.writeHandoffBatch(ctx, checks, writes, nil, changed)
	return err
}
