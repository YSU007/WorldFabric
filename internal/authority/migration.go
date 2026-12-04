package authority

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

var ErrStickyOffloadRequired = errors.New("authority-only offload requires durable sticky ownership")

// ErrDueTimerTopologyStale authorizes a fresh route lookup only for an
// unchanged source row with no recorded attempt or settlement.
var ErrDueTimerTopologyStale = fmt.Errorf("%w: due timer routing topology changed before prepare", ErrConflict)

const (
	offloadMigrationPrefix       = "offload-v1:"
	stickyBalanceMigrationPrefix = "balance-v1:"
)

// StickyBalanceMigrationID creates a stable ID for one entity attempt under
// the exact durable job revision. A retry after an abort uses a new revision.
func StickyBalanceMigrationID(revision int64, entity foundation.EntityID) string {
	return fmt.Sprintf("%s%d:%x", stickyBalanceMigrationPrefix, revision, uint64(entity))
}

// ValidStickyBalanceMigrationID reserves the automatic ID space in automatic
// namespaces. Older namespaces retain their existing public offload IDs.
func ValidStickyBalanceMigrationID(enabled bool, revision int64, id foundation.EntityID, name string) bool {
	if revision == 0 {
		return !enabled || !strings.HasPrefix(name, stickyBalanceMigrationPrefix)
	}
	return enabled && revision > 0 && name == StickyBalanceMigrationID(revision, id)
}

// OffloadMigrationID reserves a storage ID distinct from automatic handoffs.
// Existing workers and terminal stamps preserve the ID without a format change.
func OffloadMigrationID(id string) string { return offloadMigrationPrefix + id }

// IsAuthorityOffload reports whether the stored request changes only authority.
func (m Migration) IsAuthorityOffload() bool { return strings.HasPrefix(m.ID, offloadMigrationPrefix) }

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
	ID                  string            `json:"id"`
	Stage               Stage             `json:"stage"`
	StartedAt           time.Time         `json:"started_at"`
	Source              mesh.Identity     `json:"source"`
	SourceCell          foundation.CellID `json:"source_cell"`
	SourceEpoch         foundation.Epoch  `json:"source_epoch"`
	SourceFencing       string            `json:"source_fencing"`
	Target              mesh.Identity     `json:"target"`
	TargetCell          foundation.CellID `json:"target_cell"`
	TargetEpoch         foundation.Epoch  `json:"target_epoch"`
	TargetFencing       string            `json:"target_fencing,omitempty"`
	GeometryVersion     uint64            `json:"geometry_version"`
	TickFinalizeMembers int               `json:"tick_finalize_members,omitempty"`
	TimerTargetFinalize bool              `json:"timer_target_finalize,omitempty"`
	Destination         entity.Snapshot   `json:"destination"`
	Timers              []Timer           `json:"timers"`
	Key                 *CommandKey       `json:"key,omitempty"`
	Effect              *entity.Command   `json:"effect,omitempty"`
}

// Begin freezes writes and durably stages the proposed destination state.
// Nil Timers preserves the source timer list. An empty, non-nil list clears it.
func (s *Store) Begin(ctx context.Context, actor mesh.Identity, expected Record, request Migration) (Record, error) {
	return s.begin(ctx, actor, expected, request, time.Time{}, 0, 0, false)
}

// BeginStickyBalanceOffload freezes an eligible source under a pending job.
// The source Worker still performs the standard fenced migration handshake.
func (s *Store) BeginStickyBalanceOffload(ctx context.Context, actor mesh.Identity, expected Record, request Migration,
	balanceRevision int64,
) (Record, error) {
	if !s.stickyBalanceEnabled || balanceRevision <= 0 || !request.IsAuthorityOffload() {
		return Record{}, ErrConflict
	}
	return s.begin(ctx, actor, expected, request, time.Time{}, 0, balanceRevision, false)
}

// BeginDueTimerTransfer freezes the source and seals an exact due timer in
// Transferring in one transaction. The original timer and authoritative state
// stay live in the source record until the regular handoff commit.
func (s *Store) BeginDueTimerTransfer(ctx context.Context, actor mesh.Identity, expected Record, request Migration,
	cutoff time.Time, topologyRevision int64,
) (Record, error) {
	return s.beginDueTimerTransfer(ctx, actor, expected, request, cutoff, topologyRevision, false)
}

// BeginDueTimerTargetFinalize also delegates the freshly sealed timer to
// the named target. Older workers can still drive its scalar state machine.
func (s *Store) BeginDueTimerTargetFinalize(ctx context.Context, actor mesh.Identity, expected Record, request Migration,
	cutoff time.Time, topologyRevision int64,
) (Record, error) {
	return s.beginDueTimerTransfer(ctx, actor, expected, request, cutoff, topologyRevision, true)
}

func (s *Store) beginDueTimerTransfer(ctx context.Context, actor mesh.Identity, expected Record, request Migration,
	cutoff time.Time, topologyRevision int64, delegate bool,
) (Record, error) {
	if cutoff.IsZero() || topologyRevision <= 0 || request.Key == nil || request.Effect == nil || request.Timers == nil {
		return Record{}, ErrConflict
	}
	return s.begin(ctx, actor, expected, request, cutoff, topologyRevision, 0, delegate)
}

func (s *Store) begin(ctx context.Context, actor mesh.Identity, expected Record, request Migration,
	dueCutoff time.Time, topologyRevision, balanceRevision int64, delegateTimerFinalize bool,
) (Record, error) {
	id := expected.Authority.Entity
	request, err := normalizeBeginRequest(actor, id, request)
	if err != nil {
		return Record{}, err
	}

	if request.IsAuthorityOffload() && !ValidStickyBalanceMigrationID(s.stickyBalanceEnabled, balanceRevision,
		id, strings.TrimPrefix(request.ID, offloadMigrationPrefix)) {
		return Record{}, ErrConflict
	}

	request.TimerTargetFinalize = delegateTimerFinalize
	migrationKey := s.migrationKey(id, request.ID)
	keys := []string{s.recordKey(id), s.topologyKey(), s.memberKey(actor.Node), s.memberKey(request.Target.Node), migrationKey}
	if s.stickyGeometry {
		keys = append(keys, s.stickyOffloadKey())
	}
	if s.stickyBalanceEnabled {
		keys = append(keys, s.stickyBalanceKey())
	}
	if s.hasStickyGeometryStandby() {
		keys = append(keys, s.standbyRecoveryKey(), s.geometryKey())
	}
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
		if topology.StickyOwnership != request.IsAuthorityOffload() {
			return Record{}, ErrStickyOffloadRequired
		}
		if delegateTimerFinalize && topology.revision != topologyRevision && topology.admission == nil &&
			!current.Deleted && !inProgress(current.Migration) && (current.Migration == nil || current.Migration.ID != request.ID) {
			// Both absences must belong to the exact prepare read. A known
			// comparison rejection may retry this read, but an ambiguous
			// write always exits below before a different route is allowed.
			attempt, readAttempt := reads.values[migrationKey]
			receipt, readReceipt := reads.values[s.receiptKey(id, request.Key.ID)]
			if readAttempt && readReceipt && attempt.Key == "" && receipt.Key == "" {
				if _, err := s.writerCheck(ctx, reads.get, actor, current, expected); err != nil {
					return Record{}, err
				}
				return Record{}, ErrDueTimerTopologyStale
			}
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
		if topology.admission != nil {
			return Record{}, ErrFrozen
		}
		if topologyRevision != 0 && topology.revision != topologyRevision {
			return Record{}, ErrConflict
		}
		sourceCheck, err := s.writerCheck(ctx, reads.get, actor, current, expected)
		if err != nil {
			return Record{}, err
		}
		if request.IsAuthorityOffload() && current.State.Version != request.Destination.Version {
			return Record{}, ErrConflict
		}
		timers, err := migrationTimers(current, request)
		if err != nil {
			return Record{}, err
		}
		if !dueCutoff.IsZero() && !matchesDueTimerTransfer(current, request, dueCutoff) {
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
		if s.stickyBalanceEnabled {
			check, err := s.checkStickyBalanceOffload(ctx, reads.get, current, request, topology.Version, balanceRevision)
			if err != nil {
				return Record{}, err
			}
			checks = append(checks, check)
		}
		if s.hasStickyGeometryStandby() {
			for _, key := range [...]string{s.standbyRecoveryKey(), s.geometryKey()} {
				if _, found, err := reads.get(ctx, key); err != nil {
					return Record{}, err
				} else if found {
					return Record{}, ErrFrozen
				}
				checks = append(checks, authoritykv.Check{Key: key})
			}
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
		move := preparingMigration(current, actor, request, timers, time.Now().UTC())
		if !dueCutoff.IsZero() {
			move.Stage = Transferring
		}
		before := workTargets(current)
		var previousID string
		if old := current.Migration; old != nil && old.Stage == Aborted && old.Key != nil && move.Key != nil &&
			isClientOperation(move.Key.ID) && *old.Key == *move.Key {
			previousID = old.ID
		}
		current.Migration = &move
		writes := []authoritykv.Write{{Key: migrationKey, Data: usedMigrationStamp}, {Key: s.migrationBarrierKey(), Data: []byte{1}}}
		if s.stickyGeometry {
			slot := s.stickyOffloadKey()
			if _, found, err := reads.get(ctx, slot); err != nil {
				return Record{}, err
			} else if found {
				return Record{}, ErrFrozen
			}
			checks = append(checks, authoritykv.Check{Key: slot})
			writes = append(writes, authoritykv.Write{Key: slot, Data: stickyOffloadValue(id, request.ID)})
		}
		r, ok, err := s.writeRecordAtRevision(ctx, current, before, checks, writes)
		s.noteLifecycleResult(err)
		if err == nil && ok && r.Migration != nil && r.Migration.ID == move.ID && r.Migration.Stage == move.Stage {
			if events := s.lifecycle.Load(); events != nil {
				publishHandoffWithRetry(ctx, events, actor, r, r.Revision, previousID)
			}
		}
		if err != nil || ok {
			return r, err
		}
	}
}

func (s *Store) checkStickyBalanceOffload(ctx context.Context, get readKey, current Record,
	request Migration, topologyVersion uint64, balanceRevision int64,
) (authoritykv.Check, error) {
	job, present, err := s.readStickyBalance(ctx, get)
	if err != nil {
		return authoritykv.Check{}, err
	}
	if balanceRevision != 0 {
		if !present || job.Revision != balanceRevision || job.TopologyVersion != topologyVersion ||
			job.Source.Node != current.Authority.Node || job.Source.Cell != current.Authority.Cell ||
			job.Target.Node != request.Target.Node || job.Target.Cell != request.TargetCell ||
			(job.Cursor != 0 && idPart(current.Authority.Entity) <= idPart(job.Cursor)) ||
			(job.Split && !job.Target.Bounds.Owns(current.State.Position)) {
			return authoritykv.Check{}, ErrConflict
		}
	} else if present && !job.Split && job.Source.Node == request.Target.Node {
		return authoritykv.Check{}, ErrFrozen
	}
	return authoritykv.Check{Key: s.stickyBalanceKey(), Revision: job.Revision}, nil
}

func normalizeBeginRequest(actor mesh.Identity, id foundation.EntityID, request Migration) (Migration, error) {
	if request.TickFinalizeMembers != 0 || request.TimerTargetFinalize || !validName(request.ID) || !validIdentity(request.Target) || request.Target.Node == actor.Node ||
		request.TargetCell == "" || request.GeometryVersion == 0 || (request.Stage != "" && request.Stage != Preparing) {
		return Migration{}, ErrConflict
	}
	if request.IsAuthorityOffload() && (len(request.ID) == len(offloadMigrationPrefix) || request.Key != nil || request.Effect != nil || request.Timers != nil) {
		return Migration{}, ErrConflict
	}
	if request.Effect != nil && (request.Key == nil || request.Effect.Target != id || request.Effect.Validate() != nil) {
		return Migration{}, ErrConflict
	}
	if request.Key != nil {
		key, ok := canonicalKey(*request.Key)
		if !ok {
			return Migration{}, ErrConflict
		}
		request.Key = &key
	}
	if id == 0 {
		return Migration{}, ErrNotFound
	}
	return request, nil
}

func migrationTimers(current Record, request Migration) ([]Timer, error) {
	if current.Deleted {
		return nil, ErrNotFound
	}
	if inProgress(current.Migration) {
		return nil, ErrFrozen
	}
	if current.Authority.Epoch == math.MaxUint64 || !stateAdvances(current.State, request.Destination) {
		return nil, ErrConflict
	}
	timers := request.Timers
	if timers == nil {
		timers = current.Timers
	}
	if !validTimers(current.Authority.Entity, timers) || !preservesJoinExpiry(current.Timers, timers) {
		return nil, ErrConflict
	}
	return timers, nil
}

func preparingMigration(current Record, actor mesh.Identity, move Migration, timers []Timer, now time.Time) Migration {
	move.Stage = Preparing
	move.StartedAt = now
	move.Source = actor
	move.SourceCell = current.Authority.Cell
	move.SourceEpoch = current.Authority.Epoch
	move.SourceFencing = current.Fencing
	move.TargetEpoch = current.Authority.Epoch + 1
	move.TargetFencing = ""
	move.Timers = timers
	return move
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
		plan, err := s.planAdvance(ctx, &reads, actor, r, next, topology)
		if err != nil {
			return Record{}, err
		}
		if len(plan.checks) == 0 {
			return plan.record, nil
		}
		var observeChanges func(int64)
		if next == Committed {
			if events := s.lifecycle.Load(); events != nil {
				changes := handoffChanges(actor, r, plan.record, topology)
				observeChanges = func(revision int64) {
					for _, event := range changes {
						if event.Type != "" {
							publishLifecycleRecord(ctx, events, event, revision)
						}
					}
				}
			}
		}
		current, ok, err := s.persistRecord(ctx, plan.record, plan.before, plan.checks, plan.writes, true, nil, observeChanges)
		s.noteLifecycleResult(err)
		if err == nil && ok && current.Migration != nil && current.Migration.ID == migrationID && current.Migration.Stage == next {
			s.acknowledgeHandoff(ctx, actor, current)
			if next == Committed && (len(r.Timers) != 0 || len(plan.record.Timers) != 0) {
				s.observeTimerTransitions(ctx, actor.Node, r.Timers, plan.record, m.Key, Applied, migrationID, current.Revision, true, nil)
			}
		}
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
		if topology.frozen(member.Cell) {
			return Record{}, ErrFrozen
		}
		if r.Authority.Epoch == math.MaxUint64 {
			return Record{}, ErrConflict
		}
		fence, err := newFence()
		if err != nil {
			return Record{}, err
		}
		before := workTargets(r)
		formerEpoch := r.Authority.Epoch
		r.Authority = assign(id, formerEpoch+1, member)
		r.Fencing = fence
		checks := []authoritykv.Check{s.recordCheck(r), memberCheck, s.topologyCheck(topology)}
		var writes []authoritykv.Write
		aborting := inProgress(r.Migration)
		if aborting {
			if s.stickyGeometry {
				if err := s.releaseStickyOffload(ctx, reads.get, id, r.Migration.ID, &checks, &writes); err != nil {
					return Record{}, err
				}
			}
			r.Migration.Stage = Aborted
			writes, err = s.addMigrationOutcome(writes, r)
			if err != nil {
				return Record{}, err
			}
		}
		result, ok, err := s.writeRecordAtRevision(ctx, r, before, checks, writes)
		s.noteLifecycleResult(err)
		if err == nil && ok && result.Authority.Epoch == r.Authority.Epoch && identity(result.Authority) == actor {
			aborted := aborting && result.Migration != nil && result.Migration.ID == r.Migration.ID && result.Migration.Stage == Aborted
			if aborted {
				s.recordHandoffOutcome(Aborted, 1)
			}
			if events := s.lifecycle.Load(); events != nil {
				event := lifecycleRecord(runtimeevents.Recovered, actor.Node, result)
				event.OldEpoch = formerEpoch
				publishLifecycleRecord(ctx, events, event, result.Revision)
				if aborted {
					publishHandoff(ctx, events, actor, result, result.Revision)
				}
			}
		}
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
		a.TimerTargetFinalize != b.TimerTargetFinalize ||
		a.Destination.Version != b.Destination.Version || !stateAdvances(a.Destination, b.Destination) ||
		(a.Key == nil) != (b.Key == nil) || (a.Key != nil && *a.Key != *b.Key) ||
		(a.Effect == nil) != (b.Effect == nil) || (a.Effect != nil && !equalCommand(*a.Effect, *b.Effect)) {
		return false
	}
	return b.Timers == nil || sameTimers(a.Timers, b.Timers)
}

func sameTimers(a, b []Timer) bool {
	return slices.EqualFunc(a, b, sameTimer)
}

func sameTimer(a, b Timer) bool {
	return a.ID == b.ID && a.Group == b.Group && a.At.Equal(b.At) && equalCommand(a.Command, b.Command)
}

func equalCommand(a, b entity.Command) bool {
	return a.Target == b.Target && a.Kind == b.Kind && a.Vector == b.Vector && a.Key == b.Key &&
		a.ExpectedVersion == b.ExpectedVersion && a.ExpectedViewVersion == b.ExpectedViewVersion &&
		equalComponent(a.Component, b.Component)
}
