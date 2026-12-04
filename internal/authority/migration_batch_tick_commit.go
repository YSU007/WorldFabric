package authority

import (
	"context"
	"encoding/json"
	"errors"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

// The exact READY payload joins the write request. Keep large cohorts on
// the read-and-compare path to bound request volume.
const maxReadyCompareBytes = 64 << 10

// tickHandoffCommitProof retains only accepted Prepare rows and the controls
// that participated in their CAS. The snapshots are detached from the caller.
type tickHandoffCommitProof struct {
	store        *Store
	source       mesh.Identity
	target       mesh.Identity
	topology     topologySnapshot
	sourceMember authoritykv.Value
	targetMember authoritykv.Value
	sealed       []Record
}

// CommitTickHandoffBatch commits a locally prepared transfer without reading
// the Ready rows again when they exactly match the target's expected write.
// An unsupported proof or a known comparison or size failure uses the
// ordinary read-and-compare path for the original migration IDs.
func (s *Store) CommitTickHandoffBatch(ctx context.Context, actor, source, target mesh.Identity,
	entries []HandoffRef, prepared TickHandoffPreparation,
) ([]Record, error) {
	proof := prepared.commit
	if proof.matches(s, actor, source, target, entries) {
		rows, err := s.commitSealedHandoff(ctx, proof)
		if err == nil || errors.Is(err, authoritykv.ErrResultUnknown) ||
			(err != errHandoffCompareFailed && !errors.Is(err, ErrHandoffBatchLimit) && !errors.Is(err, authoritykv.ErrTransactionLimit)) {
			return rows, err
		}
	}
	return s.AdvanceBatch(ctx, actor, source, target, entries, Committed)
}

func (p *tickHandoffCommitProof) matches(s *Store, actor, source, target mesh.Identity, entries []HandoffRef) bool {
	if p == nil || p.store != s || actor != source || p.source != source || p.target != target || len(entries) != len(p.sealed) {
		return false
	}
	for i, entry := range entries {
		row := &p.sealed[i]
		if row.Authority.Entity != entry.Entity || row.Migration.ID != entry.ID {
			return false
		}
	}
	return true
}

func (s *Store) commitSealedHandoff(ctx context.Context, proof *tickHandoffCommitProof) ([]Record, error) {
	count := len(proof.sealed)
	reads := &exactRead{kv: s.kv, values: map[string]authoritykv.Value{
		proof.sourceMember.Key: proof.sourceMember,
		proof.targetMember.Key: proof.targetMember,
	}}
	checks := make([]authoritykv.Check, 0, 4*count)
	values := make([]authoritykv.ValueCheck, 0, count)
	writes := make([]authoritykv.Write, 0, 3*count)
	rows := make([]Record, 0, count)
	changed := make([]int, 0, count)
	readyBytes := 0
	var mutations []runtimeevents.Event
	captureChanges := s.lifecycle.Load() != nil
	for i, sealed := range proof.sealed {
		id := sealed.Authority.Entity
		migration := *sealed.Migration
		migration.Stage = TargetReady
		sealed.Migration = &migration
		ready, err := json.Marshal(sealed)
		if err != nil {
			return nil, err
		}
		readyBytes += len(ready)
		if readyBytes > maxReadyCompareBytes {
			return nil, ErrHandoffBatchLimit
		}
		// The target's Ready transition changes only Stage on this row.
		// The MOVE stamp was written with Prepare and is permanent. Compare
		// its original revision so a later terminal state cannot be reused.
		stamp := s.migrationKey(id, migration.ID)
		key := s.recordKey(id)
		checks = append(checks, authoritykv.Check{Key: stamp, Revision: sealed.Revision})
		values = append(values, authoritykv.ValueCheck{Key: key, Data: ready})

		plan, err := s.planAdvance(ctx, reads, proof.source, sealed, Committed, proof.topology)
		if err != nil {
			return nil, err
		}
		for _, check := range plan.checks {
			if check.Key != key {
				checks = append(checks, check)
			}
		}
		data, err := json.Marshal(plan.record)
		if err != nil {
			return nil, err
		}
		writes = append(writes, plan.writes...)
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, plan.before, plan.record)
		if err != nil {
			return nil, err
		}
		writes = append(writes, authoritykv.Write{Key: key, Data: data})
		rows = append(rows, plan.record)
		changed = append(changed, i)
		if captureChanges {
			mutations = collectHandoffChanges(mutations, count, proof.source, sealed, plan.record, proof.topology)
		}
	}
	return s.writeHandoffBatchWithValues(ctx, proof.source, Committed, checks, values, writes, rows, nil, changed, mutations)
}
