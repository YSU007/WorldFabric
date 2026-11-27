package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func prepareSealedReady(t *testing.T, sourceStore *Store, source, target mesh.Identity, count int) (TickHandoffPreparation, TickHandoffBatch, mesh.SealedReadyNotice, mesh.Member) {
	t.Helper()
	ctx := context.Background()
	request := tickBatchRequest(target, batchStarts(t, sourceStore, source, target, count))
	request.CaptureReady = true
	prepared, err := sourceStore.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || len(prepared.Included) != count {
		t.Fatalf("prepare %d rows: %d, %v", count, len(prepared.Included), err)
	}
	notice := mesh.MigrationBatchNotice{Source: source}
	for _, ref := range request.Moves {
		notice.Moves = append(notice.Moves, mesh.MigrationNotice{Entity: ref.Entity, MigrationID: ref.ID})
	}
	proof, ok := prepared.SealedReady(notice)
	if !ok || len(proof.Rows) != count {
		t.Fatalf("no exact source proof for %d accepted rows", count)
	}
	return prepared, request, proof, prepared.Target
}

func warmReadyTopology(t *testing.T, store *Store) {
	t.Helper()
	store.EnableSealedReadyTopology()
	if _, err := store.TopologyState(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestSealedReadyUsesSingleTargetCASWithSourceAndTargetFence(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	readyStore := &Store{kv: kv, prefix: s.prefix}
	warmReadyTopology(t, readyStore)
	prepared, request, proof, member := prepareSealedReady(t, s, source, target, MaxHandoffBatch)
	kv.reset()
	kv.checkValues = func(checks []authoritykv.ValueCheck) {
		if len(checks) != len(request.Moves)+2 {
			t.Fatalf("Ready CAS omitted canonical or member checks: %d", len(checks))
		}
		for _, check := range checks {
			value, found, err := kv.Memory.Get(ctx, check.Key)
			if err != nil || !found || !bytes.Equal(check.Data, value.Data) {
				t.Fatalf("CAS does not prove the exact expected value for %s: %v", check.Key, err)
			}
		}
	}
	if err := readyStore.ReadyTickHandoffBatch(ctx, member, proof); err != nil || kv.valueAttempts != 1 {
		t.Fatalf("target Ready: %v, %d attempts", err, kv.valueAttempts)
	}
	assertReadCounts(t, &kv.handoffKV, 0, 0)
	for _, move := range request.Moves {
		row := storedRecord(t, s, move.Entity)
		if identity(row.Authority) != source || row.Migration.Stage != TargetReady || row.Fencing != row.Migration.SourceFencing || row.State.Position.X != 2 {
			t.Fatalf("Ready changed owner or applied motion: %+v", row)
		}
		if _, found, err := kv.Memory.Get(ctx, s.workKey(target.Node, move.Entity)); err != nil || !found {
			t.Fatalf("target recovery index missing: %t, %v", found, err)
		}
	}
	kv.checkValues = nil
	if _, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared); err != nil || kv.valueAttempts != 2 {
		t.Fatalf("source could not Commit from V4 Ready: %v", err)
	}
}

func TestSealedReadyChangedPayloadOnlyAllowsCanonicalFallback(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	readyStore := &Store{kv: kv, prefix: s.prefix}
	warmReadyTopology(t, readyStore)
	_, request, proof, member := prepareSealedReady(t, s, source, target, 2)
	var falseRow Record
	if err := json.Unmarshal(proof.Rows[0], &falseRow); err != nil {
		t.Fatal(err)
	}
	component := falseRow.State.Components["private"]
	component.Data = []byte("forged payload")
	falseRow.State.Components["private"], falseRow.Migration.Destination.Components["private"] = component, component
	data, err := json.Marshal(falseRow)
	if err != nil {
		t.Fatal(err)
	}
	proof.Rows[0] = data
	kv.reset()
	if err := readyStore.ReadyTickHandoffBatch(ctx, member, proof); err != nil || kv.valueAttempts != 1 {
		t.Fatalf("confirmed byte mismatch should use valid canonical fallback: %v", err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
	row := storedRecord(t, s, request.Moves[0].Entity)
	if !bytes.Equal(row.State.Components["private"].Data, []byte{1}) || !bytes.Equal(row.Migration.Destination.Components["private"].Data, []byte{1}) || row.Migration.Stage != TargetReady {
		t.Fatalf("peer content persisted instead of canonical row: %+v", row)
	}
}

func TestSealedReadyUnknownDoesNotFallBack(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	readyStore := &Store{kv: kv, prefix: s.prefix}
	warmReadyTopology(t, readyStore)
	prepared, request, proof, member := prepareSealedReady(t, s, source, target, 2)
	kv.reset()
	kv.loseReply = true
	if err := readyStore.ReadyTickHandoffBatch(ctx, member, proof); !errors.Is(err, authoritykv.ErrResultUnknown) || kv.valueAttempts != 1 || kv.loseReply {
		t.Fatalf("unknown Ready CAS changed classification: %v", err)
	}
	assertReadCounts(t, &kv.handoffKV, 0, 0)
	rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared)
	if err != nil || len(rows) != 2 || rows[0].Migration.Stage != Committed || kv.valueAttempts != 2 {
		t.Fatalf("source did not prove Ready after an unknown acknowledgement: %d rows, %v", len(rows), err)
	}
}

func TestSealedReadyStaleLocalTopologyCannotBypassFreeze(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	readyStore := &Store{kv: kv, prefix: s.prefix}
	warmReadyTopology(t, readyStore)
	_, request, proof, member := prepareSealedReady(t, s, source, target, 2)
	live, err := s.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	record := topologyRecord{Topology: live.Topology, Admission: &topologyAdmission{ChangeID: "freeze", FrozenCells: []foundation.CellID{member.Cell}}}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Memory.Transact(ctx, []authoritykv.Check{s.topologyCheck(live)}, []authoritykv.Write{{Key: s.topologyKey(), Data: data}}); !ok || err != nil {
		t.Fatalf("freeze topology: %t, %v", ok, err)
	}
	kv.reset()
	if err := readyStore.ReadyTickHandoffBatch(ctx, member, proof); !errors.Is(err, ErrFrozen) || kv.valueAttempts != 1 {
		t.Fatalf("stale topology proof bypassed freeze: %v, %d attempts", err, kv.valueAttempts)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 0)
	for _, move := range request.Moves {
		if row := storedRecord(t, s, move.Entity); row.Migration.Stage != Transferring {
			t.Fatalf("frozen row was changed: %+v", row)
		}
	}
}

func TestSealedReadyColdTargetUsesClassicPath(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	readyStore := &Store{kv: kv, prefix: s.prefix}
	readyStore.EnableSealedReadyTopology()
	_, _, proof, member := prepareSealedReady(t, s, source, target, 2)
	kv.reset()
	if err := readyStore.ReadyTickHandoffBatch(ctx, member, proof); err != nil || kv.valueAttempts != 0 {
		t.Fatalf("cold target should use classic path: %v, %d attempts", err, kv.valueAttempts)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
}

func TestSealedReadyCannotAcknowledgeAsReplacedTarget(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	readyStore := &Store{kv: kv, prefix: s.prefix}
	warmReadyTopology(t, readyStore)
	_, request, proof, member := prepareSealedReady(t, s, source, target, 2)
	key := s.memberKey(target.Node)
	replacement := member
	replacement.Incarnation += "-replacement"
	data, err := json.Marshal(replacement)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: key, Revision: proof.TargetMemberRevision}},
		[]authoritykv.Write{{Key: key, Data: data}}); !ok || err != nil {
		t.Fatalf("replace live member: %t, %v", ok, err)
	}
	kv.reset()
	if err := readyStore.ReadyTickHandoffBatch(ctx, member, proof); !errors.Is(err, ErrFenced) || kv.valueAttempts != 1 {
		t.Fatalf("old target acknowledged its Ready: %v, %d attempts", err, kv.valueAttempts)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 0)
	for _, move := range request.Moves {
		if row := storedRecord(t, s, move.Entity); row.Migration.Stage != Transferring || identity(row.Authority) != source {
			t.Fatalf("stale target changed source state: %+v", row)
		}
	}
}
