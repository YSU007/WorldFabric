package authority

import (
	"context"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type migrationAdvancePlan struct {
	record Record
	before workRecipients
	checks []authoritykv.Check
	writes []authoritykv.Write
}

// planAdvance builds the canonical transition after the caller has validated
// the requested migration and actor against its reads. An empty checks slice
// denotes an idempotent observation of a stage already reached.
func (s *Store) planAdvance(ctx context.Context, reads *exactRead, actor mesh.Identity, r Record, next Stage,
	topology topologySnapshot,
) (migrationAdvancePlan, error) {
	id, m := r.Authority.Entity, r.Migration
	if topology.stickyGeometry && m.GeometryVersion != topology.EffectiveGeometryVersion() {
		return migrationAdvancePlan{}, ErrConflict
	}
	if next == Aborted {
		// A vanished destination must not prevent the still-assigned
		// source from recovering its own frozen row.
		if !topology.allows(m.Source.Node, m.SourceCell, r.State.Position) {
			return migrationAdvancePlan{}, ErrConflict
		}
	} else if !topology.allowsMigration(r, *m) {
		if inProgress(m) && topology.migrationTargetReplaced(r, *m) {
			return migrationAdvancePlan{}, asFenced(ErrNoMember)
		}
		return migrationAdvancePlan{}, ErrConflict
	}
	if m.Stage == next || (m.Stage != Aborted && next != Aborted && phase(next) < phase(m.Stage)) {
		return migrationAdvancePlan{record: r}, nil
	}
	if r.Deleted || !validTransition(m.Stage, next) {
		return migrationAdvancePlan{}, ErrConflict
	}
	if topology.frozen(m.SourceCell) || topology.frozen(m.TargetCell) {
		return migrationAdvancePlan{}, ErrFrozen
	}

	if err := reads.load(ctx, s.advanceReadKeys(nil, id, *m, next)...); err != nil {
		return migrationAdvancePlan{}, err
	}
	checks := []authoritykv.Check{s.recordCheck(r), s.topologyCheck(topology)}
	var target mesh.Member
	if next == Forwarding {
		member, targetCheck, err := s.readCurrentMember(ctx, reads.get, m.Target)
		if err != nil {
			return migrationAdvancePlan{}, asFenced(err)
		}
		if r.Authority != assign(id, m.TargetEpoch, member) || r.Fencing != m.TargetFencing {
			return migrationAdvancePlan{}, ErrFenced
		}
		checks = append(checks, targetCheck)
	} else {
		sourceChecks, err := s.advanceSourceChecks(ctx, reads.get, r, *m, actor, next)
		if err != nil {
			return migrationAdvancePlan{}, err
		}
		checks = append(checks, sourceChecks...)
		switch {
		case next == Aborted && phase(m.Stage) >= phase(TargetReady):
			actual, value, err := s.readMemberValue(ctx, reads.get, m.Target.Node)
			if err != nil {
				return migrationAdvancePlan{}, err
			}
			if memberIdentity(actual) == m.Target {
				return migrationAdvancePlan{}, ErrConflict
			}
			checks = append(checks, authoritykv.Check{Key: s.memberKey(m.Target.Node), Revision: value.Revision})
		case next == TargetReady || next == Committing || next == Recovering || next == Committed:
			member, targetCheck, err := s.readCurrentMember(ctx, reads.get, m.Target)
			if err != nil {
				return migrationAdvancePlan{}, asFenced(err)
			}
			if member.Cell != m.TargetCell {
				return migrationAdvancePlan{}, ErrFenced
			}
			checks = append(checks, targetCheck)
			target = member
		}
	}

	before := workTargets(r)
	var writes []authoritykv.Write
	if next == Committed {
		fence, err := newFence()
		if err != nil {
			return migrationAdvancePlan{}, err
		}
		m.TargetFencing = fence
		r.Authority = assign(id, m.TargetEpoch, target)
		r.Fencing = fence
		r.State = m.Destination
		r.Timers = m.Timers
		if m.Key != nil {
			receipt, found, err := s.readOperationReceipt(ctx, reads.get, id, *m.Key)
			if err != nil {
				return migrationAdvancePlan{}, err
			}
			if found {
				return migrationAdvancePlan{}, ErrConflict
			}
			checks = append(checks, authoritykv.Check{Key: receipt.Key, Revision: 0})
			receipt, err = completeReceipt(receipt, *m.Key, r, Applied, m.Effect)
			if err != nil {
				return migrationAdvancePlan{}, err
			}
			writes = append(writes, receipt)
		}
	}
	m.Stage = next
	if next == Committed || next == Aborted {
		if s.stickyGeometry {
			if err := s.releaseStickyOffload(ctx, reads.get, id, m.ID, &checks, &writes); err != nil {
				return migrationAdvancePlan{}, err
			}
		}
		var err error
		writes, err = s.addMigrationOutcome(writes, r)
		if err != nil {
			return migrationAdvancePlan{}, err
		}
	}
	return migrationAdvancePlan{record: r, before: before, checks: checks, writes: writes}, nil
}
