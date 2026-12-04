package authority

import (
	"bytes"
	"context"
	"strings"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type TimerFinalizeRef struct {
	HandoffRef
	Key             CommandKey
	PrepareRevision int64
}

// FinalizeDueTimerTransfer records one delegated Ready and commit in one CAS.
// It applies the original receipt once. An ambiguous compare result is
// resolved from the permanent stamp and receipt, even after a later handoff.
func (s *Store) FinalizeDueTimerTransfer(ctx context.Context, target, source mesh.Identity, ref TimerFinalizeRef) (bool, error) {
	if !validTimerFinalizeRef(target, source, ref) {
		return false, ErrConflict
	}
	stampKey := s.migrationKey(ref.Entity, ref.ID)
	reads, err := s.readHandoffBatch(ctx, s.recordKey(ref.Entity), stampKey, s.receiptKey(ref.Entity, ref.Key.ID),
		s.memberKey(source.Node), s.memberKey(target.Node), s.topologyKey())
	if err != nil {
		return false, err
	}
	current, err := s.recordAt(ctx, reads.get, ref.Entity)
	if err != nil {
		return false, err
	}
	stamp, found, err := reads.get(ctx, stampKey)
	if err != nil {
		return false, err
	}
	if !found {
		return false, ErrConflict
	}
	if !bytes.Equal(stamp.Data, usedMigrationStamp) {
		return false, s.proveFinalizedTimer(ctx, reads, current, stamp, target, source, ref)
	}
	m := current.Migration
	if current.Deleted || !m.IsTimerTransfer() || m.ID != ref.ID || *m.Key != ref.Key ||
		m.Source != source || m.Target != target || !m.TimerTargetFinalize || m.TickFinalizeMembers != 0 ||
		m.Stage != Transferring || m.SourceCell != current.Authority.Cell ||
		current.Revision != ref.PrepareRevision || stamp.Revision != ref.PrepareRevision ||
		m.StartedAt.IsZero() || m.SourceEpoch == 0 || m.TargetEpoch <= m.SourceEpoch || m.TargetEpoch-m.SourceEpoch != 1 ||
		m.SourceFencing == "" || m.TargetFencing != "" || m.Timers == nil ||
		!matchesDueTimerTransfer(current, *m, m.StartedAt) {
		return false, ErrConflict
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return false, err
	}
	if topology.revision == 0 || topology.StickyOwnership {
		return false, ErrConflict
	}
	ready, err := s.planAdvance(ctx, reads, target, current, TargetReady, topology)
	if err != nil {
		return false, err
	}
	committed, err := s.planAdvance(ctx, reads, target, ready.record, Committed, topology)
	if err != nil {
		return false, err
	}

	// Diff the work indexes from the actual Transferring row. The virtual
	// Ready row has never installed a target recovery marker.
	checks := append(ready.checks, committed.checks...)
	checks = append(checks, authoritykv.Check{Key: stamp.Key, Revision: stamp.Revision})
	result, applied, err := s.writeRecordAtRevision(ctx, committed.record, ready.before, checks, committed.writes)
	s.noteLifecycleResult(err)
	if err == nil && applied && result.Migration != nil && result.Migration.ID == ref.ID && result.Migration.Stage == Committed {
		s.acknowledgeHandoff(ctx, target, result)
		if events := s.lifecycle.Load(); events != nil {
			for _, event := range handoffChanges(target, current, committed.record, topology) {
				if event.Type != "" {
					publishLifecycleRecord(ctx, events, event, result.Revision)
				}
			}
		}
		s.observeTimerTransitions(ctx, target.Node, current.Timers, committed.record, m.Key, Applied, ref.ID, result.Revision, true, nil)
	}
	if err == nil && !applied {
		return false, ErrConflict
	}
	return applied, err
}

// ConfirmFinalizedDueTimerTransfer checks both immutable proofs under one
// exact read. It can return a newer canonical row after a later transfer.
func (s *Store) ConfirmFinalizedDueTimerTransfer(ctx context.Context, target, source mesh.Identity, ref TimerFinalizeRef) (Record, error) {
	if !validTimerFinalizeRef(target, source, ref) {
		return Record{}, ErrConflict
	}
	stampKey := s.migrationKey(ref.Entity, ref.ID)
	reads, err := s.readHandoffBatch(ctx, s.recordKey(ref.Entity), stampKey, s.receiptKey(ref.Entity, ref.Key.ID))
	if err != nil {
		return Record{}, err
	}
	current, err := s.recordAt(ctx, reads.get, ref.Entity)
	if err != nil {
		return Record{}, err
	}
	stamp, found, err := reads.get(ctx, stampKey)
	if err != nil {
		return Record{}, err
	}
	if !found || bytes.Equal(stamp.Data, usedMigrationStamp) {
		return Record{}, ErrConflict
	}
	if err := s.proveFinalizedTimer(ctx, reads, current, stamp, target, source, ref); err != nil {
		return Record{}, err
	}
	return current, nil
}

func validTimerFinalizeRef(target, source mesh.Identity, ref TimerFinalizeRef) bool {
	key, valid := canonicalKey(ref.Key)
	return validIdentity(target) && validIdentity(source) && source.Node != target.Node && ref.Entity != 0 &&
		validName(ref.ID) && ref.PrepareRevision > 0 && valid && key == ref.Key &&
		(strings.HasPrefix(key.ID, "fire:") || strings.HasPrefix(key.ID, "fire-plan:"))
}

func (s *Store) proveFinalizedTimer(ctx context.Context, reads *exactRead, current Record, stamp authoritykv.Value,
	target, source mesh.Identity, ref TimerFinalizeRef,
) error {
	outcome, err := decodeMigrationOutcome(stamp)
	if err != nil {
		return err
	}
	if stamp.Revision <= ref.PrepareRevision || stamp.Revision > current.Revision ||
		outcome.Stage != Committed || outcome.Source != source || outcome.Target != target {
		return ErrConflict
	}
	value, found, err := reads.get(ctx, s.receiptKey(ref.Entity, ref.Key.ID))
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
	if receipt.Outcome != Applied || receipt.Digest != ref.Key.Digest || receipt.Owner != target.Node ||
		receipt.Epoch != outcome.TargetEpoch || receipt.Version != outcome.DestinationVersion ||
		receipt.Effect == nil || !receipt.Effect.Moves() {
		return ErrConflict
	}
	return nil
}
