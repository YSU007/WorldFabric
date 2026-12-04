package authority

import (
	"bytes"
	"context"
	"encoding/json"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

// FinalizeTickHandoffBatch records local Ready and changes ownership in one
// transaction. Only the original, fully delegated cohort at the confirmed
// Prepare revision can be written. An already committed cohort is observed
// without another write. Unknown results belong to the original migration IDs.
func (s *Store) FinalizeTickHandoffBatch(ctx context.Context, target, source mesh.Identity,
	entries []HandoffRef, prepareRevision int64,
) error {
	if prepareRevision <= 0 {
		return ErrConflict
	}
	batch, err := s.observeHandoffBatch(ctx, target, source, target, entries, true)
	if err != nil {
		return err
	}
	checks := []authoritykv.Check{batch.memberCheck, s.topologyCheck(batch.topology)}
	writes := make([]authoritykv.Write, 0, 4*len(entries))
	changed := make([]int, 0, len(entries))
	var mutations []runtimeevents.Event
	captureChanges := s.lifecycle.Load() != nil
	for i, current := range batch.records {
		m := current.Migration
		if m.TickFinalizeMembers != len(entries) {
			return ErrConflict
		}
		key := s.migrationKey(current.Authority.Entity, m.ID)
		stamp, found, err := batch.reads.get(ctx, key)
		if err != nil {
			return err
		}
		if !found {
			return ErrConflict
		}
		if m.Stage == Committed || m.Stage == Forwarding {
			if err := batch.validateCommitted(current); err != nil {
				return err
			}
			outcome := migrationStatusDetail(*m)
			outcome.Stage = Committed
			expected, err := json.Marshal(outcome)
			if err != nil {
				return err
			}
			if stamp.Revision <= prepareRevision || stamp.Revision > current.Revision || !bytes.Equal(stamp.Data, expected) {
				return ErrConflict
			}
			continue
		}
		if m.Stage != Transferring || current.Revision != prepareRevision ||
			stamp.Revision != prepareRevision || !bytes.Equal(stamp.Data, usedMigrationStamp) {
			return ErrConflict
		}

		ready, err := s.planAdvance(ctx, batch.reads, target, current, TargetReady, batch.topology)
		if err != nil {
			return err
		}
		committed, err := s.planAdvance(ctx, batch.reads, target, ready.record, Committed, batch.topology)
		if err != nil {
			return err
		}
		data, err := json.Marshal(committed.record)
		if err != nil {
			return err
		}
		checks = append(checks, authoritykv.Check{Key: stamp.Key, Revision: stamp.Revision})
		checks = append(checks, ready.checks...)
		checks = append(checks, committed.checks...)
		writes = append(writes, committed.writes...)
		// The target index entry of the planned intermediate Ready state
		// was never written. Diff work recipients from actual Transferring.
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, ready.before, committed.record)
		if err != nil {
			return err
		}
		writes = append(writes, authoritykv.Write{Key: s.recordKey(current.Authority.Entity), Data: data})
		batch.records[i] = committed.record
		changed = append(changed, i)
		if captureChanges {
			mutations = collectHandoffChanges(mutations, len(entries), target, current, committed.record, batch.topology)
		}
	}
	if len(changed) > 0 && len(changed) != len(entries) {
		return ErrConflict
	}
	_, err = s.writeHandoffBatch(ctx, target, Committed, checks, writes, nil, batch.records, changed, mutations)
	return err
}
