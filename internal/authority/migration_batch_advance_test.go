package authority

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func startPhaseBatch(t *testing.T, s *Store, source, target mesh.Identity, width int) ([]HandoffRef, []Record) {
	t.Helper()
	ctx := context.Background()
	refs := make([]HandoffRef, width)
	originals := make([]Record, width)
	for i := range refs {
		record := createAt(t, s, source, 2)
		timer := Timer{
			ID: "pending", At: time.Now().UTC().Add(time.Hour),
			Command: entity.Command{Kind: entity.Move, Target: record.Authority.Entity, Vector: foundation.Vec2{X: 12}},
		}
		record, err := s.Commit(ctx, source, record, Update{State: record.State, Timers: []Timer{timer}})
		if err != nil {
			t.Fatal(err)
		}
		request := transfer(record, target, fmt.Sprintf("batch-%d", i))
		if _, err := s.Begin(ctx, source, record, request); err != nil {
			t.Fatal(err)
		}
		refs[i], originals[i] = HandoffRef{Entity: record.Authority.Entity, ID: request.ID}, record
	}
	return refs, originals
}

func TestAdvanceBatchOneTransactionPerPhaseAndReplay(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	work := openWorkIndex(t, s)
	refs, originals := startPhaseBatch(t, s, source, target, MaxHandoffBatch)
	// Require results to follow caller order rather than etcd storage order.
	refs[0], refs[1] = refs[1], refs[0]
	originals[0], originals[1] = originals[1], originals[0]
	for _, phase := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed, Forwarding} {
		actor := source
		if phase == TargetReady || phase == Forwarding {
			actor = target
		}
		kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
		results, err := s.AdvanceBatch(ctx, actor, source, target, refs, phase)
		if err != nil || len(results) != len(refs) {
			t.Fatalf("batch stage %s: results=%d err=%v", phase, len(results), err)
		}
		assertReadCounts(t, kv, 1, 1)
		for i, record := range results {
			if record.Authority.Entity != refs[i].Entity || record.Migration == nil ||
				record.Migration.ID != refs[i].ID || record.Migration.Stage != phase ||
				record.Revision != results[0].Revision || !reflect.DeepEqual(record.Timers, originals[i].Timers) {
				t.Fatalf("invalid result at %s for row %d: %+v", phase, i, record)
			}
			old := originals[i]
			if phase == Committed || phase == Forwarding {
				if identity(record.Authority) != target || record.Authority.Epoch != old.Authority.Epoch+1 ||
					record.Fencing == old.Fencing || record.State.Position.X != 12 {
					t.Fatalf("authority not moved atomically: old=%+v new=%+v", old, record)
				}
			} else if record.Authority != old.Authority || record.Fencing != old.Fencing || record.State.Position != old.State.Position {
				t.Fatalf("preparing stage leaked new authority: old=%+v new=%+v", old, record)
			}
		}

		replayed, err := s.AdvanceBatch(ctx, actor, source, target, refs, phase)
		if err != nil || !reflect.DeepEqual(replayed, results) {
			t.Fatalf("idempotent %s: same=%t err=%v", phase, reflect.DeepEqual(replayed, results), err)
		}
		assertReadCounts(t, kv, 2, 1)
	}
	left, err := work.List(ctx, source.Node, false)
	if err != nil || len(left.Indexed) != 0 {
		t.Fatalf("source work index retained committed rows: %+v %v", left.Indexed, err)
	}
	right, err := work.List(ctx, target.Node, false)
	if err != nil || len(right.Indexed) != len(refs) {
		t.Fatalf("target work index missed committed rows: %+v %v", right.Indexed, err)
	}
	if _, err := s.Commit(ctx, source, originals[0], Update{State: originals[0].State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old writer not fenced: %v", err)
	}
}

func TestAdvanceBatchProtectsAlreadyAdvancedRecordInMixedRetry(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs, _ := startPhaseBatch(t, s, source, target, 2)
	if _, err := s.AdvanceBatch(ctx, source, source, target, refs, Frozen); err != nil {
		t.Fatal(err)
	}
	advance(t, s, source, refs[0].Entity, refs[0].ID, Transferring)

	kv.before = func() { advance(t, s, target, refs[0].Entity, refs[0].ID, TargetReady) }
	if _, err := s.AdvanceBatch(ctx, source, source, target, refs, Transferring); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed idempotent row not fenced: %v", err)
	}
	if r, err := s.Get(ctx, refs[1].Entity); err != nil || r.Migration.Stage != Frozen {
		t.Fatalf("batch wrote a subset after failed comparison: %+v %v", r, err)
	}
	mixed, err := s.AdvanceBatch(ctx, source, source, target, refs, Transferring)
	if err != nil || mixed[0].Migration.Stage != TargetReady || mixed[1].Migration.Stage != Transferring ||
		mixed[0].Revision >= mixed[1].Revision {
		t.Fatalf("mixed retry lost the advanced stage or changed its revision: %+v %v", mixed, err)
	}
}

func TestAdvanceBatchUnknownCommitRequiresObservation(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs, _ := startPhaseBatch(t, s, source, target, 2)
	for _, phase := range []Stage{Frozen, Transferring, TargetReady, Committing} {
		actor := source
		if phase == TargetReady {
			actor = target
		}
		if _, err := s.AdvanceBatch(ctx, actor, source, target, refs, phase); err != nil {
			t.Fatal(err)
		}
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
		if !ok || revision == 0 || err != nil {
			t.Fatalf("discarding invalid acknowledgement: %t %d %v", ok, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	if rows, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed); rows != nil || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("expected unknown transaction result: rows=%+v err=%v", rows, err)
	}
	assertReadCounts(t, kv, 1, 1)
	rows, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed)
	if err != nil || len(rows) != len(refs) || rows[0].Revision != rows[1].Revision ||
		identity(rows[0].Authority) != target || identity(rows[1].Authority) != target {
		t.Fatalf("commit did not move the whole set: %+v %v", rows, err)
	}
	assertReadCounts(t, kv, 2, 1)
}

func TestAdvanceBatchRejectsInvalidCohortAndPeer(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs, _ := startPhaseBatch(t, s, source, target, 2)
	wrongID := []HandoffRef{refs[0], {Entity: refs[1].Entity, ID: "unrelated"}}
	if _, err := s.AdvanceBatch(ctx, source, source, target, wrongID, Frozen); !errors.Is(err, ErrConflict) {
		t.Fatalf("unexpected mismatched ID result: %v", err)
	}
	wrongTarget := mesh.Identity{Node: target.Node, Incarnation: "other"}
	if _, err := s.AdvanceBatch(ctx, source, source, wrongTarget, refs, Frozen); !errors.Is(err, ErrConflict) {
		t.Fatalf("unexpected mismatched target result: %v", err)
	}
	if _, err := s.AdvanceBatch(ctx, source, source, target, []HandoffRef{refs[0], refs[0]}, Frozen); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate entity accepted: %v", err)
	}
	if _, err := s.AdvanceBatch(ctx, target, source, target, refs, Frozen); !errors.Is(err, ErrFenced) {
		t.Fatalf("wrong actor accepted: %v", err)
	}

	keyed := createAt(t, s, source, 3)
	request := transfer(keyed, target, "keyed")
	key := commandKey("intent", "one settlement")
	request.Key = &key
	if _, err := s.Begin(ctx, source, keyed, request); err != nil {
		t.Fatal(err)
	}
	unsupported := []HandoffRef{refs[0], {Entity: keyed.Authority.Entity, ID: request.ID}}
	if _, err := s.AdvanceBatch(ctx, source, source, target, unsupported, Frozen); !errors.Is(err, ErrConflict) {
		t.Fatalf("mixed receipt-bearing migration accepted: %v", err)
	}
	changedTimers := addTimer(t, s, source, createAt(t, s, source, 3))
	timerRequest := transfer(changedTimers, target, "changes-timers")
	timerRequest.Timers = []Timer{}
	if _, err := s.Begin(ctx, source, changedTimers, timerRequest); err != nil {
		t.Fatal(err)
	}
	timerRef := HandoffRef{Entity: changedTimers.Authority.Entity, ID: timerRequest.ID}
	if _, err := s.AdvanceBatch(ctx, source, source, target, []HandoffRef{refs[0], timerRef}, Frozen); !errors.Is(err, ErrConflict) {
		t.Fatalf("mixed timer-changing migration accepted: %v", err)
	}
	for _, ref := range append(refs, unsupported[1], timerRef) {
		record, err := s.Get(ctx, ref.Entity)
		if err != nil || record.Migration.Stage != Preparing {
			t.Fatalf("invalid batch changed row %d: %+v %v", ref.Entity, record, err)
		}
	}

	for _, phase := range []Stage{Frozen, Transferring} {
		if _, err := s.AdvanceBatch(ctx, source, source, target, refs, phase); err != nil {
			t.Fatal(err)
		}
	}
	kv.before = func() {
		if err := s.Detach(ctx, target); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AdvanceBatch(ctx, target, source, target, refs, TargetReady); !errors.Is(err, ErrConflict) {
		t.Fatalf("retiring target must invalidate Ready CAS: %v", err)
	}
	for _, ref := range refs {
		record, err := s.Get(ctx, ref.Entity)
		if err != nil || record.Migration.Stage != Transferring || identity(record.Authority) != source {
			t.Fatalf("retired target changed row %d: %+v %v", ref.Entity, record, err)
		}
	}
}
