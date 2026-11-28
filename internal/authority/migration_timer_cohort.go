package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// MaxDueTimerHandoffBatch bounds a cohort whose transactions include receipts
// and both work indexes. The normal byte and transaction limits also apply.
const MaxDueTimerHandoffBatch = 8

// DueTimerHandoffRef binds a migration ID to its original timer receipt.
type DueTimerHandoffRef struct {
	HandoffRef
	Key CommandKey
}

// DueTimerHandoffStart proves which sampled record proposed the timer.
type DueTimerHandoffStart struct {
	DueTimerHandoffRef
	Revision int64
}

// DueTimerHandoffBatch groups a single source's due timers by target Cell.
type DueTimerHandoffBatch struct {
	TargetNode       foundation.NodeID
	TargetCell       foundation.CellID
	TopologyRevision int64
	Cutoff           time.Time
	Moves            []DueTimerHandoffStart
}

// BeginDueTimerHandoffBatch seals every proposed transfer in one transaction.
// The sealed records retain the original timers until Commit. An uncertain
// result, including a reused migration stamp, must be reconciled by the
// original IDs. A known rejection leaves every proposed transfer unwritten.
func (s *Store) BeginDueTimerHandoffBatch(ctx context.Context, actor mesh.Identity, req DueTimerHandoffBatch) (mesh.Member, []Record, error) {
	count := len(req.Moves)
	if count == 0 || count > MaxDueTimerHandoffBatch {
		return mesh.Member{}, nil, ErrHandoffBatchLimit
	}
	if !validIdentity(actor) {
		return mesh.Member{}, nil, ErrFenced
	}
	if !validName(string(req.TargetNode)) || req.TargetNode == actor.Node || !validName(string(req.TargetCell)) ||
		req.TopologyRevision <= 0 || req.Cutoff.IsZero() {
		return mesh.Member{}, nil, ErrConflict
	}
	entries := make([]DueTimerHandoffRef, count)
	for i, move := range req.Moves {
		if move.Revision <= 0 {
			return mesh.Member{}, nil, ErrConflict
		}
		entries[i] = move.DueTimerHandoffRef
	}
	reads, err := s.readDueTimerHandoffBatch(ctx, actor.Node, req.TargetNode, entries)
	if err != nil {
		return mesh.Member{}, nil, err
	}
	// A used stamp can outlive the current row and current topology.
	// Reconcile the original outcome before considering a new intent.
	for _, move := range entries {
		if _, found, err := reads.get(ctx, s.migrationKey(move.Entity, move.ID)); err != nil {
			return mesh.Member{}, nil, err
		} else if found {
			return mesh.Member{}, nil, authoritykv.ErrResultUnknown
		}
	}
	top, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return mesh.Member{}, nil, err
	}
	if top.revision != req.TopologyRevision {
		return mesh.Member{}, nil, ErrConflict
	}
	if top.admission != nil {
		return mesh.Member{}, nil, ErrFrozen
	}
	source, sourceCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return mesh.Member{}, nil, asFenced(err)
	}
	target, memberValue, err := s.readMemberValue(ctx, reads.get, req.TargetNode)
	if err != nil {
		return mesh.Member{}, nil, asFenced(err)
	}
	if memberValue.Revision == 0 {
		return mesh.Member{}, nil, asFenced(ErrNoMember)
	}
	if target.Cell != req.TargetCell {
		return mesh.Member{}, nil, ErrFenced
	}
	plan := s.newBeginBatchPlan(count, sourceCheck, authoritykv.Check{Key: memberValue.Key, Revision: memberValue.Revision}, top)
	rows := make([]Record, count)
	changed := make([]int, count)
	started := time.Now().UTC()
	for i, move := range req.Moves {
		current, err := s.recordAt(ctx, reads.get, move.Entity)
		if err != nil {
			return mesh.Member{}, nil, err
		}
		if current.Authority != assign(move.Entity, current.Authority.Epoch, source) {
			return mesh.Member{}, nil, ErrFenced
		}
		if current.Revision != move.Revision {
			return mesh.Member{}, nil, ErrConflict
		}
		if current.Deleted {
			return mesh.Member{}, nil, ErrNotFound
		}
		if inProgress(current.Migration) {
			return mesh.Member{}, nil, ErrFrozen
		}
		intent, err := dueTimerHandoffIntent(current, move.DueTimerHandoffRef, req.Cutoff, target, top)
		if err != nil {
			return mesh.Member{}, nil, err
		}
		timers, err := migrationTimers(current, intent)
		if err != nil {
			return mesh.Member{}, nil, err
		}
		receipt, found, err := s.readOperationReceipt(ctx, reads.get, move.Entity, move.Key)
		if err != nil {
			return mesh.Member{}, nil, err
		}
		if found {
			return mesh.Member{}, nil, ErrConflict
		}

		stamp := s.migrationKey(move.Entity, move.ID)
		plan.checks = append(plan.checks, s.recordCheck(current), authoritykv.Check{Key: stamp}, authoritykv.Check{Key: receipt.Key})
		plan.writes = append(plan.writes, authoritykv.Write{Key: stamp, Data: usedMigrationStamp})
		before := workTargets(current)
		migration := preparingMigration(current, actor, intent, timers, started)
		migration.Stage = Transferring
		current.Migration = &migration
		plan.writes, err = s.appendDueTimerHandoffRow(ctx, &plan.checks, plan.writes, before, current)
		if err != nil {
			return mesh.Member{}, nil, err
		}
		rows[i], changed[i] = current, i
	}
	rows, err = s.writeDueTimerHandoffBatch(ctx, plan.checks, plan.writes, rows, changed)
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
		return mesh.Member{}, nil, err
	}
	return target, rows, err
}

func dueTimerHandoffIntent(current Record, ref DueTimerHandoffRef, cutoff time.Time, target mesh.Member,
	top topologySnapshot,
) (Migration, error) {
	due := current.DueTimerIndex(cutoff)
	if due < 0 {
		return Migration{}, ErrConflict
	}
	timer := current.Timers[due]
	key, err := timer.FiringKey()
	if err != nil || key != ref.Key || !timer.Command.Moves() {
		return Migration{}, ErrConflict
	}
	record, err := entity.Restore(current.State)
	if err != nil {
		return Migration{}, err
	}
	if err := record.Apply(timer.Command); err != nil {
		return Migration{}, err
	}
	remaining := make([]Timer, 0, len(current.Timers)-1)
	remaining = append(remaining, current.Timers[:due]...)
	remaining = append(remaining, current.Timers[due+1:]...)
	intent := Migration{
		ID: ref.ID, Target: memberIdentity(target), TargetCell: target.Cell, GeometryVersion: top.EffectiveGeometryVersion(),
		Destination: record.Snapshot(), Key: &key, Effect: &timer.Command, Timers: remaining,
	}
	if !top.allowsMigration(current, intent) {
		return Migration{}, ErrConflict
	}
	return intent, nil
}

// AdvanceDueTimerHandoffBatch drives the existing Ready, Committing and
// Committed transitions. It requires a current target to acknowledge Ready,
// durable Ready for Committing, and durable Committing for settlement.
// Returned records retain input order. An entire terminal replay returns
// current records without writing any timer effect again.
func (s *Store) AdvanceDueTimerHandoffBatch(ctx context.Context, actor, source, target mesh.Identity,
	entries []DueTimerHandoffRef, next Stage,
) ([]Record, error) {
	if len(entries) == 0 || len(entries) > MaxDueTimerHandoffBatch {
		return nil, ErrHandoffBatchLimit
	}
	if !validIdentity(source) || !validIdentity(target) || source.Node == target.Node ||
		(next != TargetReady && next != Committing && next != Committed) {
		return nil, ErrConflict
	}
	if !mayAdvance(actor, Migration{Source: source, Target: target}, next) {
		return nil, ErrFenced
	}
	reads, err := s.readDueTimerHandoffBatch(ctx, source.Node, target.Node, entries)
	if err != nil {
		return nil, err
	}
	top, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return nil, err
	}
	if top.revision == 0 {
		return nil, ErrConflict
	}
	from, fromCheck, err := s.readCurrentMember(ctx, reads.get, source)
	if err != nil {
		return nil, asFenced(err)
	}
	to, toCheck, err := s.readCurrentMember(ctx, reads.get, target)
	if err != nil {
		return nil, asFenced(err)
	}
	if top.frozen(from.Cell) || top.frozen(to.Cell) {
		return nil, ErrFrozen
	}
	checks := []authoritykv.Check{fromCheck, toCheck, s.topologyCheck(top)}
	rows := make([]Record, len(entries))
	changed := make([]int, 0, len(entries))
	var writes []authoritykv.Write
	var terminal bool
	for i, ref := range entries {
		current, err := s.recordAt(ctx, reads.get, ref.Entity)
		if err != nil {
			return nil, err
		}
		m := current.Migration
		if current.Deleted || m == nil || m.ID != ref.ID || m.Source != source || m.Target != target ||
			m.SourceCell != from.Cell || m.TargetCell != to.Cell || m.SourceEpoch == 0 || m.TargetEpoch == 0 ||
			m.TargetEpoch != m.SourceEpoch+1 || m.SourceFencing == "" ||
			m.Key == nil || *m.Key != ref.Key || m.Effect == nil || m.TickFinalizeMembers != 0 ||
			!top.allowsMigration(current, *m) {
			return nil, ErrConflict
		}
		stampKey := s.migrationKey(ref.Entity, ref.ID)
		stamp, found, err := reads.get(ctx, stampKey)
		if err != nil {
			return nil, err
		}
		if !found || stamp.Revision <= 0 || stamp.Revision > current.Revision {
			return nil, ErrConflict
		}
		if m.Stage == Committed || m.Stage == Forwarding {
			if err := s.validateCommittedDueTimer(ctx, reads.get, current, to, ref, stamp); err != nil {
				return nil, err
			}
			terminal = true
			rows[i] = current
			continue
		}
		if current.Authority != assign(ref.Entity, m.SourceEpoch, from) || m.SourceFencing != current.Fencing ||
			m.TargetFencing != "" {
			return nil, ErrFenced
		}
		if !bytes.Equal(stamp.Data, usedMigrationStamp) {
			return nil, ErrConflict
		}
		checks = append(checks, authoritykv.Check{Key: stampKey, Revision: stamp.Revision})
		// Every timer list element is at or after the earliest deadline.
		// The original cutoff was checked at Begin; re-prove the exact
		// first timer and proposed post-state without a new clock cutoff.
		if len(current.Timers) == 0 || !matchesDueTimerTransfer(current, *m, current.Timers[0].At) {
			return nil, ErrConflict
		}
		if next == Committed && m.Stage != Committing {
			return nil, ErrConflict
		}
		plan, err := s.planAdvance(ctx, reads, actor, current, next, top)
		if err != nil {
			return nil, err
		}
		rows[i] = plan.record
		if len(plan.checks) == 0 {
			checks = append(checks, s.recordCheck(current))
			continue
		}
		checks = append(checks, plan.checks...)
		writes = append(writes, plan.writes...)
		writes, err = s.appendDueTimerHandoffRow(ctx, &checks, writes, plan.before, plan.record)
		if err != nil {
			return nil, err
		}
		changed = append(changed, i)
	}
	if terminal && len(changed) != 0 {
		return nil, ErrConflict
	}
	return s.writeDueTimerHandoffBatch(ctx, checks, writes, rows, changed)
}

func (s *Store) readDueTimerHandoffBatch(ctx context.Context, source, target foundation.NodeID,
	refs []DueTimerHandoffRef,
) (*exactRead, error) {
	keys := []string{s.topologyKey(), s.memberKey(source), s.memberKey(target)}
	seen := make(map[foundation.EntityID]struct{}, len(refs))
	for _, ref := range refs {
		key, valid := canonicalKey(ref.Key)
		if _, duplicate := seen[ref.Entity]; duplicate || ref.Entity == 0 || !validName(ref.ID) ||
			!valid || key != ref.Key ||
			(!strings.HasPrefix(key.ID, "fire:") && !strings.HasPrefix(key.ID, "fire-plan:")) {
			return nil, ErrConflict
		}
		seen[ref.Entity] = struct{}{}
		keys = append(keys, s.recordKey(ref.Entity), s.migrationKey(ref.Entity, ref.ID), s.receiptKey(ref.Entity, key.ID))
	}
	return s.readHandoffBatch(ctx, keys...)
}

func (s *Store) appendDueTimerHandoffRow(ctx context.Context, checks *[]authoritykv.Check, writes []authoritykv.Write,
	before workRecipients, row Record,
) ([]authoritykv.Write, error) {
	data, err := json.Marshal(row)
	if err != nil {
		return nil, err
	}
	writes, err = s.appendCanonicalWork(ctx, checks, writes, before, row)
	if err != nil {
		return nil, err
	}
	return append(writes, authoritykv.Write{Key: s.recordKey(row.Authority.Entity), Data: data}), nil
}

func (s *Store) writeDueTimerHandoffBatch(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	rows []Record, changed []int,
) ([]Record, error) {
	out, err := s.writeHandoffBatchWithValues(ctx, checks, nil, writes, rows, changed)
	if err != errHandoffCompareFailed {
		return out, err
	}
	if err := s.rejectedEventWrite(ctx, checks); err != nil {
		return nil, err
	}
	return nil, ErrConflict
}

// ConfirmDueTimerHandoffBatch returns the current records and topology for
// read-only target projection. A retired source cannot authorize a write,
// but its absence does not invalidate an already committed timer settlement.
func (s *Store) ConfirmDueTimerHandoffBatch(ctx context.Context, target, source mesh.Identity,
	refs []DueTimerHandoffRef,
) ([]Record, TopologyState, error) {
	if len(refs) == 0 || len(refs) > MaxDueTimerHandoffBatch {
		return nil, TopologyState{}, ErrHandoffBatchLimit
	}
	if !validIdentity(source) || !validIdentity(target) || source.Node == target.Node {
		return nil, TopologyState{}, ErrConflict
	}
	reads, err := s.readDueTimerHandoffBatch(ctx, source.Node, target.Node, refs)
	if err != nil {
		return nil, TopologyState{}, err
	}
	to, _, err := s.readCurrentMember(ctx, reads.get, target)
	if err != nil {
		return nil, TopologyState{}, asFenced(err)
	}
	top, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return nil, TopologyState{}, err
	}
	if top.revision == 0 {
		return nil, TopologyState{}, ErrConflict
	}
	rows := make([]Record, len(refs))
	for i, ref := range refs {
		current, err := s.recordAt(ctx, reads.get, ref.Entity)
		if err != nil {
			return nil, TopologyState{}, err
		}
		m := current.Migration
		if current.Deleted || m == nil || m.ID != ref.ID || m.Source != source || m.Target != target ||
			m.TargetCell != to.Cell || m.SourceEpoch == 0 || m.TargetEpoch == 0 ||
			m.TargetEpoch != m.SourceEpoch+1 || m.TickFinalizeMembers != 0 ||
			!top.allowsMigration(current, *m) {
			return nil, TopologyState{}, ErrConflict
		}
		if top.frozen(m.SourceCell) || top.frozen(m.TargetCell) {
			return nil, TopologyState{}, ErrFrozen
		}
		stamp, found, err := reads.get(ctx, s.migrationKey(ref.Entity, ref.ID))
		if err != nil {
			return nil, TopologyState{}, err
		}
		if !found {
			return nil, TopologyState{}, ErrConflict
		}
		if err := s.validateCommittedDueTimer(ctx, reads.get, current, to, ref, stamp); err != nil {
			return nil, TopologyState{}, err
		}
		rows[i] = current
	}
	return rows, top.state(), nil
}

func (s *Store) validateCommittedDueTimer(ctx context.Context, get readKey, current Record, target mesh.Member,
	ref DueTimerHandoffRef, stamp authoritykv.Value,
) error {
	m := current.Migration
	if (m.Stage != Committed && m.Stage != Forwarding) || m.Key == nil || *m.Key != ref.Key ||
		m.Effect == nil || !m.Effect.Moves() || m.Effect.Target != ref.Entity || m.Destination.ID != ref.Entity ||
		stamp.Revision <= 0 || stamp.Revision > current.Revision {
		return ErrConflict
	}
	if current.Authority != assign(ref.Entity, m.TargetEpoch, target) ||
		m.TargetFencing == "" || current.Fencing != m.TargetFencing {
		return ErrFenced
	}
	outcome := migrationStatusDetail(*m)
	outcome.Stage = Committed
	encoded, err := json.Marshal(outcome)
	if err != nil {
		return err
	}
	if !bytes.Equal(stamp.Data, encoded) {
		return ErrConflict
	}
	value, found, err := get(ctx, s.receiptKey(ref.Entity, ref.Key.ID))
	if err != nil {
		return err
	}
	if !found || value.Revision != stamp.Revision {
		return ErrConflict
	}
	receipt, err := readReceipt(value, ref.Entity, ref.Key.ID)
	if err != nil {
		return err
	}
	if receipt.Digest != ref.Key.Digest || receipt.Outcome != Applied || receipt.Owner != target.Node ||
		receipt.Epoch != m.TargetEpoch || receipt.Version != m.Destination.Version ||
		receipt.ViewVersion != m.Destination.ViewVersion ||
		receipt.Effect == nil || !equalCommand(*receipt.Effect, *m.Effect) {
		return ErrConflict
	}
	return nil
}
