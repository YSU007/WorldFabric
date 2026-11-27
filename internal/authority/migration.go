package authority

import (
	"context"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type Stage string

const (
	Active       Stage = "ACTIVE"
	Preparing    Stage = "PREPARING"
	Frozen       Stage = "FROZEN"
	Transferring Stage = "TRANSFERRING"
	TargetReady  Stage = "TARGET_READY"
	Committing   Stage = "COMMITTING"
	Committed    Stage = "COMMITTED"
	Forwarding   Stage = "FORWARDING"
	Aborted      Stage = "ABORTED"
	Recovering   Stage = "RECOVERING"
)

type Migration struct {
	ID              string            `json:"id"`
	Stage           Stage             `json:"stage"`
	StartedAt       time.Time         `json:"started_at"`
	Source          mesh.Identity     `json:"source"`
	SourceCell      foundation.CellID `json:"source_cell"`
	SourceEpoch     foundation.Epoch  `json:"source_epoch"`
	SourceFencing   string            `json:"source_fencing"`
	Target          mesh.Identity     `json:"target"`
	TargetCell      foundation.CellID `json:"target_cell"`
	TargetEpoch     foundation.Epoch  `json:"target_epoch"`
	TargetFencing   string            `json:"target_fencing,omitempty"`
	GeometryVersion uint64            `json:"geometry_version"`
	Destination     entity.Snapshot   `json:"destination"`
	Timers          []Timer           `json:"timers"`
	Key             *CommandKey       `json:"key,omitempty"`
	Effect          *entity.Command   `json:"effect,omitempty"`
}

// Begin freezes writes and durably stages the proposed destination state.
// Nil Timers preserves the source timer list. An empty, non-nil list clears it.
func (s *Store) Begin(ctx context.Context, actor mesh.Identity, expected Record, request Migration) (Record, error) {
	id := expected.Authority.Entity
	if !validName(request.ID) || !validIdentity(request.Target) || request.Target.Node == actor.Node ||
		request.TargetCell == "" || request.GeometryVersion == 0 || (request.Stage != "" && request.Stage != Preparing) {
		return Record{}, ErrConflict
	}
	if request.Effect != nil && (request.Key == nil || request.Effect.Target != id || request.Effect.Validate() != nil) {
		return Record{}, ErrConflict
	}
	if request.Key != nil {
		key, ok := canonicalKey(*request.Key)
		if !ok {
			return Record{}, ErrConflict
		}
		request.Key = &key
	}
	if id == 0 {
		return Record{}, ErrNotFound
	}

	migrationKey := s.migrationKey(id, request.ID)
	keys := []string{s.recordKey(id), s.topologyKey(), s.memberKey(actor.Node), s.memberKey(request.Target.Node), migrationKey}
	if request.Key != nil {
		keys = append(keys, s.receiptKey(id, request.Key.ID))
	}
	for {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, keys...); err != nil {
			return Record{}, err
		}
		current, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return Record{}, err
		}
		topology, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return Record{}, err
		}
		if !topology.allowsMigration(current, request) {
			return Record{}, ErrConflict
		}
		if old := current.Migration; old != nil && old.ID == request.ID {
			if old.Source != actor || expected.Fencing != old.SourceFencing {
				return Record{}, ErrFenced
			}
			if _, _, err := s.readCurrentMember(ctx, reads.get, actor); err != nil {
				return Record{}, asFenced(err)
			}
			if !sameIntent(*old, request) {
				return Record{}, ErrConflict
			}
			return current, nil
		}
		sourceCheck, err := s.writerCheck(ctx, reads.get, actor, current, expected)
		if err != nil {
			return Record{}, err
		}
		if current.Deleted {
			return Record{}, ErrNotFound
		}
		if inProgress(current.Migration) {
			return Record{}, ErrFrozen
		}
		if current.Authority.Epoch == math.MaxUint64 || !stateAdvances(current.State, request.Destination) {
			return Record{}, ErrConflict
		}
		timers := request.Timers
		if timers == nil {
			timers = current.Timers
		}
		if !validTimers(id, timers) {
			return Record{}, ErrConflict
		}
		target, targetCheck, err := s.readCurrentMember(ctx, reads.get, request.Target)
		if err != nil {
			return Record{}, err
		}
		if target.Cell != request.TargetCell {
			return Record{}, ErrConflict
		}
		if _, found, err := reads.get(ctx, migrationKey); err != nil {
			return Record{}, err
		} else if found {
			return Record{}, ErrConflict
		}

		checks := []authoritykv.Check{
			s.recordCheck(current), sourceCheck, targetCheck, {Key: migrationKey, Revision: 0}, s.topologyCheck(topology),
		}
		if request.Key != nil {
			receipt, found, err := s.readOperationReceipt(ctx, reads.get, id, *request.Key)
			if err != nil {
				return Record{}, err
			}
			if found {
				return Record{}, ErrConflict
			}
			checks = append(checks, authoritykv.Check{Key: receipt.Key, Revision: 0})
		}
		move := request
		move.Stage = Preparing
		move.StartedAt = time.Now().UTC()
		move.Source = actor
		move.SourceCell = current.Authority.Cell
		move.SourceEpoch = current.Authority.Epoch
		move.SourceFencing = current.Fencing
		move.TargetEpoch = current.Authority.Epoch + 1
		move.TargetFencing = ""
		move.Timers = timers
		before := workTargets(current)
		current.Migration = &move
		writes := []authoritykv.Write{{Key: migrationKey, Data: []byte{1}}, {Key: s.migrationBarrierKey(), Data: []byte{1}}}
		r, ok, err := s.writeRecordAtRevision(ctx, current, before, checks, writes)
		if err != nil || ok {
			return r, err
		}
	}
}

// Advance compares the entity revision, required member revisions, and the
// current stage. Committed atomically installs the new authority and receipt.
func (s *Store) Advance(ctx context.Context, actor mesh.Identity, id foundation.EntityID, migrationID string, next Stage) (Record, error) {
	return s.advance(ctx, actor, id, migrationID, next, nil)
}

// AdvanceFrom advances a migration already observed by the caller. The
// captured record only identifies candidate keys to read. It confers no write
// authority, and the current canonical stage and fences still decide the CAS.
func (s *Store) AdvanceFrom(ctx context.Context, actor mesh.Identity, captured Record, next Stage) (Record, error) {
	if captured.Migration == nil {
		return Record{}, ErrConflict
	}
	return s.advance(ctx, actor, captured.Authority.Entity, captured.Migration.ID, next, captured.Migration)
}

func (s *Store) advance(ctx context.Context, actor mesh.Identity, id foundation.EntityID, migrationID string, next Stage, hint *Migration) (Record, error) {
	if !validName(migrationID) || phase(next) == 0 {
		return Record{}, ErrConflict
	}
	if id == 0 {
		return Record{}, ErrNotFound
	}
	for {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		reads := exactRead{kv: s.kv}
		keys := []string{s.recordKey(id), s.topologyKey(), s.memberKey(actor.Node)}
		if hint != nil && validIdentity(hint.Source) && validIdentity(hint.Target) {
			keys = s.advanceReadKeys(keys, id, *hint, next)
		}
		if err := reads.load(ctx, keys...); err != nil {
			return Record{}, err
		}
		r, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return Record{}, err
		}
		m := r.Migration
		if m == nil || m.ID != migrationID {
			return Record{}, ErrConflict
		}
		if !mayAdvance(actor, *m, next) {
			return Record{}, ErrFenced
		}
		if _, _, err := s.readCurrentMember(ctx, reads.get, actor); err != nil {
			return Record{}, asFenced(err)
		}
		topology, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return Record{}, err
		}
		if !topology.allowsMigration(r, *m) {
			return Record{}, ErrConflict
		}
		if m.Stage == next || (m.Stage != Aborted && next != Aborted && phase(next) < phase(m.Stage)) {
			return r, nil
		}
		if r.Deleted || !validTransition(m.Stage, next) {
			return Record{}, ErrConflict
		}

		if err := reads.load(ctx, s.advanceReadKeys(nil, id, *m, next)...); err != nil {
			return Record{}, err
		}
		checks := []authoritykv.Check{s.recordCheck(r), s.topologyCheck(topology)}
		var target mesh.Member
		if next == Forwarding {
			member, targetCheck, err := s.readCurrentMember(ctx, reads.get, m.Target)
			if err != nil {
				return Record{}, asFenced(err)
			}
			if r.Authority != assign(id, m.TargetEpoch, member) || r.Fencing != m.TargetFencing {
				return Record{}, ErrFenced
			}
			checks = append(checks, targetCheck)
		} else {
			sourceChecks, err := s.advanceSourceChecks(ctx, reads.get, r, *m, actor, next)
			if err != nil {
				return Record{}, err
			}
			checks = append(checks, sourceChecks...)
			switch {
			case next == Aborted && phase(m.Stage) >= phase(TargetReady):
				actual, value, err := s.readMemberValue(ctx, reads.get, m.Target.Node)
				if err != nil {
					return Record{}, err
				}
				if memberIdentity(actual) == m.Target {
					return Record{}, ErrConflict
				}
				checks = append(checks, authoritykv.Check{Key: s.memberKey(m.Target.Node), Revision: value.Revision})
			case next == TargetReady || next == Committing || next == Recovering || next == Committed:
				member, targetCheck, err := s.readCurrentMember(ctx, reads.get, m.Target)
				if err != nil {
					return Record{}, asFenced(err)
				}
				if member.Cell != m.TargetCell {
					return Record{}, ErrFenced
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
				return Record{}, err
			}
			m.TargetFencing = fence
			r.Authority = assign(id, m.TargetEpoch, target)
			r.Fencing = fence
			r.State = m.Destination
			r.Timers = m.Timers
			if m.Key != nil {
				receipt, found, err := s.readOperationReceipt(ctx, reads.get, id, *m.Key)
				if err != nil {
					return Record{}, err
				}
				if found {
					return Record{}, ErrConflict
				}
				checks = append(checks, authoritykv.Check{Key: receipt.Key, Revision: 0})
				receipt, err = completeReceipt(receipt, *m.Key, r, Applied, m.Effect)
				if err != nil {
					return Record{}, err
				}
				writes = append(writes, receipt)
			}
		}
		m.Stage = next
		current, ok, err := s.writeRecordAtRevision(ctx, r, before, checks, writes)
		if err != nil || ok {
			return current, err
		}
	}
}

// Recover reattaches durable state to the current incarnation of its
// existing Node. An unresolved pre-Commit handoff is atomically aborted.
func (s *Store) Recover(ctx context.Context, actor mesh.Identity, id foundation.EntityID) (Record, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, s.recordKey(id), s.topologyKey(), s.memberKey(actor.Node)); err != nil {
			return Record{}, err
		}
		member, memberCheck, err := s.readCurrentMember(ctx, reads.get, actor)
		if err != nil {
			return Record{}, asFenced(err)
		}
		r, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return Record{}, err
		}
		if r.Deleted {
			return Record{}, ErrNotFound
		}
		if r.Authority.Node != member.Node || r.Authority.Cell != member.Cell {
			return Record{}, ErrFenced
		}
		topology, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return Record{}, err
		}
		if !topology.allows(member.Node, member.Cell, r.State.Position) {
			return Record{}, ErrFenced
		}
		if identity(r.Authority) == actor {
			return r, nil
		}
		if r.Authority.Epoch == math.MaxUint64 {
			return Record{}, ErrConflict
		}
		fence, err := newFence()
		if err != nil {
			return Record{}, err
		}
		before := workTargets(r)
		r.Authority = assign(id, r.Authority.Epoch+1, member)
		r.Fencing = fence
		if inProgress(r.Migration) {
			r.Migration.Stage = Aborted
		}
		checks := []authoritykv.Check{s.recordCheck(r), memberCheck, s.topologyCheck(topology)}
		result, ok, err := s.writeRecordAtRevision(ctx, r, before, checks, nil)
		if err != nil || ok {
			return result, err
		}
	}
}

func (s *Store) advanceReadKeys(keys []string, id foundation.EntityID, m Migration, next Stage) []string {
	if next == Forwarding {
		return keys // The actor is the target and its member was loaded already.
	}
	keys = append(keys, s.memberKey(m.Source.Node))
	if next == TargetReady || next == Committing || next == Recovering || next == Committed ||
		(next == Aborted && phase(m.Stage) >= phase(TargetReady)) {
		keys = append(keys, s.memberKey(m.Target.Node))
	}
	if next == Recovering || (next == Committed && m.Stage == Recovering) {
		keys = append(keys, s.leasedMemberKey(m.Source.Node))
	}
	if next == Committed && m.Key != nil {
		if key, ok := canonicalKey(*m.Key); ok {
			keys = append(keys, s.receiptKey(id, key.ID))
		}
	}
	return keys
}

func (s *Store) advanceSourceChecks(ctx context.Context, get readKey, r Record, m Migration, actor mesh.Identity, next Stage) ([]authoritykv.Check, error) {
	source, value, err := s.readMemberValue(ctx, get, m.Source.Node)
	if err != nil {
		return nil, asFenced(err)
	}
	memberCheck := authoritykv.Check{Key: s.memberKey(m.Source.Node), Revision: value.Revision}
	if value.Revision != 0 {
		if memberIdentity(source) != m.Source {
			return nil, asFenced(ErrNoMember)
		}
		if r.Authority != assign(r.Authority.Entity, m.SourceEpoch, source) || r.Fencing != m.SourceFencing {
			return nil, ErrFenced
		}
		return []authoritykv.Check{memberCheck}, nil
	}
	if actor != m.Target ||
		!((next == Recovering && (m.Stage == TargetReady || m.Stage == Committing)) ||
			(next == Committed && m.Stage == Recovering)) {
		return nil, asFenced(ErrNoMember)
	}
	// The persisted Ready authorizes the old source fence. The absence of
	// its leased key permits only the registered target to finish a recovery.
	if !validIdentity(m.Source) || identity(r.Authority) != m.Source || r.Authority.Cell != m.SourceCell ||
		r.Authority.Epoch != m.SourceEpoch || r.Fencing != m.SourceFencing {
		return nil, ErrFenced
	}
	leaseKey := s.leasedMemberKey(m.Source.Node)
	lease, found, err := get(ctx, leaseKey)
	if err != nil {
		return nil, err
	}
	if !found || lease.Revision <= 0 || string(lease.Data) != m.Source.Incarnation {
		return nil, asFenced(ErrNoMember)
	}
	return []authoritykv.Check{memberCheck, {Key: leaseKey, Revision: lease.Revision}}, nil
}

func validTransition(from, next Stage) bool {
	switch next {
	case Frozen:
		return from == Preparing
	case Transferring:
		return from == Frozen
	case TargetReady:
		return from == Transferring
	case Committing:
		return from == TargetReady
	case Recovering:
		return from == TargetReady || from == Committing
	case Committed:
		return from == TargetReady || from == Committing || from == Recovering
	case Forwarding:
		return from == Committed
	case Aborted:
		return inProgress(&Migration{Stage: from})
	default:
		return false
	}
}

func mayAdvance(actor mesh.Identity, m Migration, next Stage) bool {
	switch next {
	case TargetReady, Forwarding:
		return actor == m.Target
	case Committing, Committed, Recovering:
		return actor == m.Source || actor == m.Target
	default:
		return actor == m.Source
	}
}

func inProgress(m *Migration) bool {
	return m != nil && phase(m.Stage) >= phase(Preparing) && phase(m.Stage) < phase(Committed)
}

func phase(stage Stage) int {
	switch stage {
	case Preparing:
		return 1
	case Frozen:
		return 2
	case Transferring:
		return 3
	case TargetReady:
		return 4
	case Committing:
		return 5
	case Recovering:
		return 6
	case Committed:
		return 7
	case Forwarding:
		return 8
	case Aborted:
		return 9
	default:
		return 0
	}
}

func sameIntent(a, b Migration) bool {
	if a.Target != b.Target || a.TargetCell != b.TargetCell || a.GeometryVersion != b.GeometryVersion ||
		a.Destination.Version != b.Destination.Version || !stateAdvances(a.Destination, b.Destination) ||
		(a.Key == nil) != (b.Key == nil) || (a.Key != nil && *a.Key != *b.Key) ||
		(a.Effect == nil) != (b.Effect == nil) || (a.Effect != nil && !equalCommand(*a.Effect, *b.Effect)) {
		return false
	}
	return b.Timers == nil || slices.EqualFunc(a.Timers, b.Timers, func(a, b Timer) bool {
		return a.ID == b.ID && a.Group == b.Group && a.At.Equal(b.At) && equalCommand(a.Command, b.Command)
	})
}

func equalCommand(a, b entity.Command) bool {
	return a.Target == b.Target && a.Kind == b.Kind && a.Vector == b.Vector && a.Key == b.Key &&
		a.ExpectedVersion == b.ExpectedVersion && a.ExpectedViewVersion == b.ExpectedViewVersion &&
		equalComponent(a.Component, b.Component)
}
