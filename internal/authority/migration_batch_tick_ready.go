package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func (s *Store) sealedTickRows(sealed []Record, writes []authoritykv.Write) [][]byte {
	rows := make([][]byte, 0, len(sealed))
	for _, write := range writes {
		if len(rows) == len(sealed) {
			break
		}
		if write.Key == s.recordKey(sealed[len(rows)].Authority.Entity) {
			rows = append(rows, write.Data)
		}
	}
	return rows
}

// SealedReady builds the optional peer proof from an acknowledged Prepare.
// A failed or uncertain Prepare never provides these exact values.
func (p TickHandoffPreparation) SealedReady(notice mesh.MigrationBatchNotice) (mesh.SealedReadyNotice, bool) {
	proof := p.commit
	if proof == nil || proof.source != notice.Source || len(notice.Moves) == 0 || len(notice.Moves) != len(proof.encoded) {
		return mesh.SealedReadyNotice{}, false
	}
	for i, ref := range notice.Moves {
		row := &proof.sealed[i]
		if row.Authority.Entity != ref.Entity || row.Migration.ID != ref.MigrationID {
			return mesh.SealedReadyNotice{}, false
		}
	}
	result := mesh.SealedReadyNotice{
		MigrationBatchNotice: notice, PrepareRevision: proof.sealed[0].Revision, TopologyRevision: proof.topology.revision,
		SourceMemberRevision: proof.sourceMember.Revision, TargetMemberRevision: proof.targetMember.Revision,
		Rows: make([][]byte, len(proof.encoded)),
	}
	for i, data := range proof.encoded {
		result.Rows[i] = bytes.Clone(data)
	}
	return result, true
}

// ReadyTickHandoffBatch durably acknowledges a cohort on a registered target.
// It uses the exact source rows only when the target's own cached topology
// and one atomic value-and-revision comparison confirm all supplied evidence.
func (s *Store) ReadyTickHandoffBatch(ctx context.Context, target mesh.Member, notice mesh.SealedReadyNotice) error {
	actor := memberIdentity(target)
	if !validMember(target) || !validIdentity(notice.Source) || notice.Source.Node == target.Node ||
		len(notice.Moves) == 0 || len(notice.Moves) > MaxHandoffBatch || len(notice.Rows) != len(notice.Moves) ||
		!earlierRevision(notice.TopologyRevision, notice.PrepareRevision) ||
		!earlierRevision(notice.SourceMemberRevision, notice.PrepareRevision) ||
		!earlierRevision(notice.TargetMemberRevision, notice.PrepareRevision) {
		return ErrConflict
	}
	refs := make([]HandoffRef, len(notice.Moves))
	var total int
	for i, move := range notice.Moves {
		refs[i] = HandoffRef{Entity: move.Entity, ID: move.MigrationID}
		if len(notice.Rows[i]) == 0 {
			return ErrConflict
		}
		total += len(notice.Rows[i])
	}
	if live := s.readyTopology.Load(); live != nil && live.revision == notice.TopologyRevision && total <= maxReadyCompareBytes {
		if _, supported := s.kv.(authoritykv.ValueRevisionStore); supported {
			err := s.readySealedHandoff(ctx, target, refs, notice, *live)
			if err == nil || errors.Is(err, authoritykv.ErrResultUnknown) ||
				(err != errHandoffCompareFailed && !errors.Is(err, ErrHandoffBatchLimit) && !errors.Is(err, authoritykv.ErrTransactionLimit)) {
				return err
			}
		}
	}
	_, err := s.AdvanceBatch(ctx, actor, notice.Source, actor, refs, TargetReady)
	return err
}

func earlierRevision(actual, pending int64) bool { return actual > 0 && actual < pending }

func (s *Store) readySealedHandoff(ctx context.Context, target mesh.Member, refs []HandoffRef,
	notice mesh.SealedReadyNotice, live topologySnapshot,
) error {
	actor := memberIdentity(target)
	sourceKey, targetKey := s.memberKey(notice.Source.Node), s.memberKey(target.Node)
	rows := make([]Record, len(refs))
	var group *Migration
	seen := make(map[foundation.EntityID]struct{}, len(refs))
	for i, ref := range refs {
		// The record key is stable. Its requested identity and migration
		// are both part of the exact value proven by the transaction.
		if ref.Entity == 0 || !validName(ref.ID) {
			return ErrConflict
		}
		key := s.recordKey(ref.Entity)
		row, err := decodeRecord(authoritykv.Value{Key: key, Revision: notice.PrepareRevision, Data: notice.Rows[i]})
		if err != nil || row.Authority.Entity != ref.Entity {
			return ErrConflict
		}
		if _, duplicate := seen[ref.Entity]; duplicate {
			return ErrConflict
		}
		seen[ref.Entity] = struct{}{}
		if err := validateHandoffBatchRow(row, ref, notice.Source, actor, actor, target, live, group); err != nil {
			return err
		}
		if row.Migration.Stage != Transferring || row.Migration.TargetFencing != "" {
			return ErrConflict
		}
		group = row.Migration
		rows[i] = row
	}

	// A peer-supplied revision is not an incarnation proof. Bind the actual
	// values as well. Source identity comes from the exact canonical row and
	// target identity comes from this process's own member configuration.
	a := rows[0].Authority
	source := mesh.Member{Node: a.Node, Incarnation: a.Incarnation, Cell: a.Cell, Endpoint: a.Endpoint}
	sourceBytes, err := json.Marshal(source)
	if err != nil {
		return err
	}
	targetBytes, err := json.Marshal(target)
	if err != nil {
		return err
	}
	reads := &exactRead{kv: s.kv, values: map[string]authoritykv.Value{
		sourceKey: {Key: sourceKey, Revision: notice.SourceMemberRevision, Data: sourceBytes},
		targetKey: {Key: targetKey, Revision: notice.TargetMemberRevision, Data: targetBytes},
	}}
	checks := make([]authoritykv.Check, 0, 5*len(refs))
	values := make([]authoritykv.ValueCheck, 0, len(refs)+2)
	values = append(values, authoritykv.ValueCheck{Key: sourceKey, Data: sourceBytes}, authoritykv.ValueCheck{Key: targetKey, Data: targetBytes})
	writes := make([]authoritykv.Write, 0, 2*len(refs))
	changed := make([]int, 0, len(refs))
	for i, row := range rows {
		ref := refs[i]
		key := s.recordKey(ref.Entity)
		plan, err := s.planAdvance(ctx, reads, actor, row, TargetReady, live)
		if err != nil {
			return err
		}
		data, err := json.Marshal(plan.record)
		if err != nil {
			return err
		}
		checks = append(checks, plan.checks...)
		checks = append(checks, authoritykv.Check{Key: s.migrationKey(ref.Entity, ref.ID), Revision: notice.PrepareRevision})
		values = append(values, authoritykv.ValueCheck{Key: key, Data: notice.Rows[i]})
		writes = append(writes, plan.writes...)
		writes = s.workUpdates(writes, plan.before, plan.record)
		writes = append(writes, authoritykv.Write{Key: key, Data: data})
		rows[i] = plan.record
		changed = append(changed, i)
	}
	_, err = s.writeHandoffBatchWithValues(ctx, checks, values, writes, rows, changed)
	return err
}
