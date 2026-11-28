package authority

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type commitValueKV struct {
	handoffKV
	valueAttempts int
	loseReply     bool
	checkValues   func([]authoritykv.ValueCheck)
}

func (k *commitValueKV) TransactValueRevision(ctx context.Context, checks []authoritykv.Check, values []authoritykv.ValueCheck, writes []authoritykv.Write) (bool, int64, error) {
	k.valueAttempts++
	if k.checkValues != nil {
		k.checkValues(values)
	}
	ok, revision, err := k.Memory.TransactValueRevision(ctx, checks, values, writes)
	if ok && err == nil && k.loseReply {
		k.loseReply = false
		return false, 0, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrTransactionLimit)
	}
	return ok, revision, err
}

func (k *commitValueKV) reset() { k.batchReads, k.pointReads, k.writes, k.valueAttempts = 0, 0, 0, 0 }

func prepareTickCommit(t *testing.T, s *Store, source, target mesh.Identity, n int) (TickHandoffPreparation, TickHandoffBatch, []HandoffBatchStart) {
	t.Helper()
	ctx := context.Background()
	starts := batchStarts(t, s, source, target, n)
	request := tickBatchRequest(target, starts)
	starts[0].Expected = addTimer(t, s, source, starts[0].Expected)
	request.Cutoff = starts[0].Expected.Timers[0].At.Add(-time.Second)
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || prepared.commit == nil || len(prepared.Included) != n {
		t.Fatalf("prepare %d moves: %+v, %v", n, prepared, err)
	}
	return prepared, request, starts
}

func TestTickCommitUsesExactDurableReadyBytesWithoutReading(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	prepared, request, starts := prepareTickCommit(t, s, source, target, MaxHandoffBatch)
	if _, err := s.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); err != nil {
		t.Fatal(err)
	}
	kv.reset()
	kv.checkValues = func(checks []authoritykv.ValueCheck) {
		if len(checks) != len(request.Moves) {
			t.Fatalf("wrong exact compare count %d", len(checks))
		}
		for i, check := range checks {
			value, found, err := kv.Memory.Get(ctx, s.recordKey(request.Moves[i].Entity))
			if err != nil || !found || check.Key != value.Key || !bytes.Equal(check.Data, value.Data) {
				t.Fatalf("expected Ready row does not match durable row %s: %v", check.Key, err)
			}
		}
	}
	rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared)
	if err != nil || len(rows) != len(request.Moves) || kv.valueAttempts != 1 {
		t.Fatalf("single CAS commit: %d rows, %d attempts, %v", len(rows), kv.valueAttempts, err)
	}
	assertReadCounts(t, &kv.handoffKV, 0, 0)
	for i, row := range rows {
		old := starts[i].Expected
		if identity(row.Authority) != target || row.Authority.Epoch != old.Authority.Epoch+1 || row.Fencing == old.Fencing ||
			row.Fencing != row.Migration.TargetFencing || row.State.Position.X != 12 || row.State.Version != old.State.Version+1 ||
			!sameTimers(row.Timers, old.Timers) || row.Revision != rows[0].Revision || row.Migration.Stage != Committed {
			t.Fatalf("unexpected committed row %d: %+v", row.Authority.Entity, row)
		}
		wantMigrationEvidence(t, s, request.Moves[i], Committed, MigrationEvidenceTerminal)
	}
	if _, err := s.Commit(ctx, source, starts[0].Expected, Update{State: starts[0].Expected.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old fence still accepted: %v", err)
	}
}

func TestTickCommitRefusesReadyAcknowledgementWithoutDurableReady(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	prepared, request, _ := prepareTickCommit(t, s, source, target, 2)
	kv.reset()
	if rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared); len(rows) != 0 || !errors.Is(err, ErrConflict) {
		t.Fatalf("accepted Ready without target write: %+v, %v", rows, err)
	}
	assertReadCountsWithPoints(t, &kv.handoffKV, 1, 1, 0)
	if kv.valueAttempts != 1 {
		t.Fatalf("expected known exact value mismatch, got %d attempts", kv.valueAttempts)
	}
	for _, ref := range request.Moves {
		row := storedRecord(t, s, ref.Entity)
		if identity(row.Authority) != source || row.Migration.Stage != Transferring || row.State.Position.X != 2 {
			t.Fatalf("unready origin changed: %+v", row)
		}
	}
}

func TestTickCommitByteMismatchUsesCanonicalSemanticPath(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	prepared, request, _ := prepareTickCommit(t, s, source, target, 2)
	if _, err := s.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); err != nil {
		t.Fatal(err)
	}
	key := s.recordKey(request.Moves[0].Entity)
	stored, found, err := kv.Memory.Get(ctx, key)
	if !found || err != nil {
		t.Fatalf("lookup Ready fixture: %t, %v", found, err)
	}
	move := storedRecord(t, s, request.Moves[0].Entity).Migration
	utc := move.StartedAt.Format(time.RFC3339Nano)
	local := move.StartedAt.In(time.FixedZone("alternate", 3600)).Format(time.RFC3339Nano)
	data := bytes.Replace(stored.Data, []byte(utc), []byte(local), 1)
	if bytes.Equal(stored.Data, data) {
		t.Fatal("fixture did not re-encode the same instant with an offset")
	}
	if ok, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: key, Revision: stored.Revision}}, []authoritykv.Write{{Key: key, Data: data}}); !ok || err != nil {
		t.Fatalf("fixture Ready formatting: %t, %v", ok, err)
	}
	kv.reset()
	rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared)
	if err != nil || len(rows) != len(request.Moves) || kv.valueAttempts != 1 || rows[0].Migration.Stage != Committed || rows[1].Revision != rows[0].Revision {
		t.Fatalf("whole-cohort compare fallback: %+v, %d attempts, %v", rows, kv.valueAttempts, err)
	}
	assertReadCountsWithPoints(t, &kv.handoffKV, 1, 1, 1)
}

func TestTickCommitUnknownAppliedComparisonNeverFallsBack(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	prepared, request, starts := prepareTickCommit(t, s, source, target, 2)
	if _, err := s.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); err != nil {
		t.Fatal(err)
	}
	kv.reset()
	kv.loseReply = true
	if rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared); len(rows) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown reply changed classification: %+v, %v", rows, err)
	}
	assertReadCounts(t, &kv.handoffKV, 0, 0)
	if kv.valueAttempts != 1 || kv.loseReply {
		t.Fatalf("reply not lost from applied CAS, tries=%d", kv.valueAttempts)
	}
	for i, ref := range request.Moves {
		row := storedRecord(t, s, ref.Entity)
		if row.Migration.ID != ref.ID || row.Migration.Stage != Committed || row.Authority.Epoch != starts[i].Expected.Authority.Epoch+1 ||
			row.State.Version != starts[i].Expected.State.Version+1 || !sameTimers(row.Timers, starts[i].Expected.Timers) {
			t.Fatalf("unknown reply lost or duplicated migration: %+v", row)
		}
		wantMigrationEvidence(t, s, ref, Committed, MigrationEvidenceTerminal)
	}
}

func TestTickCommitLargeComparedPayloadDoesNotDispatchFastCAS(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, kv)
	starts := make([]HandoffBatchStart, MaxHandoffBatch)
	for i := range starts {
		row, err := s.Create(ctx, source, entity.Spec{
			Kind: "large", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
			Components: map[string]entity.Component{"private": {Data: bytes.Repeat([]byte("a"), 4<<10)}},
		})
		if err != nil {
			t.Fatal(err)
		}
		starts[i] = HandoffBatchStart{Expected: row, Request: Migration{ID: fmt.Sprint(i)}}
	}
	request := tickBatchRequest(target, starts)
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || prepared.commit != nil || len(prepared.Included) != len(starts) {
		t.Fatalf("large prepare: %d rows, %v", len(prepared.Included), err)
	}
	if _, err := s.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); err != nil {
		t.Fatal(err)
	}
	kv.reset()
	rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared)
	if err != nil || len(rows) != len(request.Moves) || kv.valueAttempts != 0 {
		t.Fatalf("over-budget value CAS was dispatched: %d rows, %d attempts, %v", len(rows), kv.valueAttempts, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
}

type revisionOnlyHandoffBackend interface {
	authoritykv.ScopedStore
	authoritykv.RevisionStore
}

func TestTickCommitWithoutValueComparisonUsesClassicCAS(t *testing.T) {
	ctx := context.Background()
	kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
	s, source, target := setupTopology(t, struct{ revisionOnlyHandoffBackend }{kv})
	request := tickBatchRequest(target, batchStarts(t, s, source, target, 2))
	prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
	if err != nil || len(prepared.Included) != 2 || prepared.commit != nil {
		t.Fatalf("prepare on legacy backend: %+v, %v", prepared, err)
	}
	if _, err := s.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady); err != nil {
		t.Fatal(err)
	}
	kv.reset()
	rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, request.Moves, prepared)
	if err != nil || len(rows) != 2 || kv.valueAttempts != 0 {
		t.Fatalf("legacy commit was not classic CAS: %d rows, %d value compares, %v", len(rows), kv.valueAttempts, err)
	}
	assertReadCounts(t, &kv.handoffKV, 1, 1)
}
