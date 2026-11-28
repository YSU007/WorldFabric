package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type handoffKV struct {
	*authoritykv.Memory
	batchReads int
	pointReads int
	writes     int
	batchError error
	before     func()
	after      func(bool, int64, error) (bool, int64, error)
}

func (k *handoffKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	k.pointReads++
	return k.Memory.Get(ctx, key)
}

func (k *handoffKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	k.batchReads++
	if k.batchError != nil {
		return nil, k.batchError
	}
	return k.Memory.GetMany(ctx, keys)
}

func (k *handoffKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	k.writes++
	before, after := k.before, k.after
	k.before, k.after = nil, nil
	if before != nil {
		before()
	}
	ok, rev, err := k.Memory.TransactRevision(ctx, checks, writes)
	if after != nil {
		return after(ok, rev, err)
	}
	return ok, rev, err
}

func assertReadCounts(t *testing.T, kv *handoffKV, batches, writes int) {
	t.Helper()
	assertReadCountsWithPoints(t, kv, batches, 0, writes)
}

func assertReadCountsWithPoints(t *testing.T, kv *handoffKV, batches, points, writes int) {
	t.Helper()
	if kv.batchReads != batches || kv.pointReads != points || kv.writes != writes {
		t.Fatalf("calls batches=%d point=%d writes=%d, want %d/%d/%d", kv.batchReads, kv.pointReads, kv.writes, batches, points, writes)
	}
}

func testHandoff(t *testing.T, s *Store, source, target mesh.Identity, stage Stage) (Record, Migration) {
	t.Helper()
	ctx := context.Background()
	start := addTimer(t, s, source, createAt(t, s, source, 2))
	id := start.Authority.Entity
	key := commandKey("handoff-operation", "destination intent")
	effect := entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 12}}
	move := Migration{
		ID: "handoff", Target: target, TargetCell: "east", GeometryVersion: 1, Destination: moving(start.State, 12),
		Key: &key, Effect: &effect,
	}
	current, err := s.Begin(ctx, source, start, move)
	if err != nil {
		t.Fatal(err)
	}
	for _, next := range []Stage{Frozen, Transferring, TargetReady, Committing} {
		if current.Migration.Stage == stage {
			break
		}
		actor := source
		if next == TargetReady {
			actor = target
		}
		current, err = s.Advance(ctx, actor, id, move.ID, next)
		if err != nil {
			t.Fatal(err)
		}
	}
	if current.Migration.Stage != stage {
		t.Fatalf("fixture at %s, want %s", current.Migration.Stage, stage)
	}
	return current, move
}

func TestHandoffBatchesReadsAndReturnsAcknowledgedRevision(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	start := createAt(t, s, source, 2)
	move := Migration{
		ID: "intent", Target: target, TargetCell: "east", GeometryVersion: 1,
		Destination: moving(start.State, 12),
	}
	kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
	current, err := s.Begin(ctx, source, start, move)
	if err != nil {
		t.Fatal(err)
	}
	id := current.Authority.Entity
	assertReadCounts(t, kv, 1, 1)
	for _, step := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed, Forwarding} {
		actor := source
		if step == TargetReady || step == Forwarding {
			actor = target
		}
		current, err = s.Advance(ctx, actor, id, move.ID, step)
		if err != nil {
			t.Fatal(err)
		}
	}
	assertReadCounts(t, kv, 10, 7)
	stored := storedRecord(t, s, id)
	if !reflect.DeepEqual(stored, current) || current.Authority.Epoch != 2 || current.Fencing == start.Fencing {
		t.Fatalf("stored row and acknowledged handoff diverge: %+v != %+v", stored, current)
	}
}

func TestHandoffUnknownCommitPreservesOneReceipt(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	ready, move := testHandoff(t, s, source, target, Committing)
	id := ready.Authority.Entity
	before := kv.writes
	kv.pointReads = 0
	kv.after = func(ok bool, rev int64, err error) (bool, int64, error) {
		if !ok || rev <= 0 || err != nil {
			t.Fatalf("commit did not apply: %v %d %v", ok, rev, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	if _, err := s.Advance(ctx, source, id, move.ID, Committed); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous commit = %v", err)
	}
	if kv.writes != before+1 || kv.pointReads != 0 {
		t.Fatalf("ambiguous commit was retried or read back implicitly: writes %d, reads %d", kv.writes-before, kv.pointReads)
	}
	after, err := s.Advance(ctx, source, id, move.ID, Committed)
	if err != nil || after.Authority.Node != target.Node || after.Authority.Epoch != ready.Authority.Epoch+1 ||
		after.State.Position != move.Destination.Position || after.Migration.Stage != Committed || kv.writes != before+1 {
		t.Fatalf("retry did not resolve original commit: %+v %v", after, err)
	}
	if found, err := s.LookupReceipt(ctx, id, *move.Key); err != nil || !found {
		t.Fatalf("migration receipt missing after ambiguous commit: %v %v", found, err)
	}
}

func loseSourceMembership(t *testing.T, s *Store, source mesh.Identity, leased bool) {
	t.Helper()
	ctx := context.Background()
	if leased {
		// Emulate the permanent lease proof that outlives an expired member
		// key. Native lease expiry has separate process-level coverage.
		if ok, err := s.kv.Transact(ctx, nil, []authoritykv.Write{
			{Key: s.leasedMemberKey(source.Node), Data: []byte(source.Incarnation)},
		}); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	if err := s.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
}

func TestHandoffTargetRecoversAfterReadyAndSourceLeaseLoss(t *testing.T) {
	ctx := context.Background()
	for _, stage := range []Stage{TargetReady, Committing} {
		t.Run(string(stage), func(t *testing.T) {
			s, source, target := setupTopology(t, authoritykv.NewMemory())
			ready, move := testHandoff(t, s, source, target, stage)
			id := ready.Authority.Entity
			loseSourceMembership(t, s, source, true)
			if _, err := s.Advance(ctx, target, id, move.ID, Committed); !errors.Is(err, ErrFenced) {
				t.Fatalf("expired source skipped Recovering: %v", err)
			}
			recovering, err := s.Advance(ctx, target, id, move.ID, Recovering)
			if err != nil || recovering.Authority != ready.Authority || recovering.Fencing != ready.Fencing ||
				recovering.State.Version != ready.State.Version || recovering.Migration.Stage != Recovering {
				t.Fatalf("recovering changed old rights prematurely: %+v %v", recovering, err)
			}
			final, err := s.Advance(ctx, target, id, move.ID, Committed)
			if err != nil || final.Authority.Node != target.Node || final.Authority.Epoch != ready.Authority.Epoch+1 ||
				final.Fencing == ready.Fencing || final.State.Position != move.Destination.Position ||
				!reflect.DeepEqual(final.Timers, ready.Timers) {
				t.Fatalf("target did not finish handoff: %+v %v", final, err)
			}
			if found, err := s.LookupReceipt(ctx, id, *move.Key); err != nil || !found {
				t.Fatalf("receipt lost during recovery: %v %v", found, err)
			}
		})
	}
}

func TestHandoffRecoveryRequiresPersistedReadyAndLeaseProof(t *testing.T) {
	ctx := context.Background()
	for _, stage := range []Stage{Transferring, TargetReady} {
		t.Run(string(stage), func(t *testing.T) {
			s, source, target := setupTopology(t, authoritykv.NewMemory())
			r, move := testHandoff(t, s, source, target, stage)
			loseSourceMembership(t, s, source, stage == Transferring)
			want := ErrConflict
			if stage == TargetReady {
				want = ErrFenced
			}
			if _, err := s.Advance(ctx, target, r.Authority.Entity, move.ID, Recovering); !errors.Is(err, want) {
				t.Fatalf("recovery lacked authorization but got %v", err)
			}
			if stored := storedRecord(t, s, r.Authority.Entity); stored.Authority != r.Authority || stored.Migration.Stage != stage {
				t.Fatalf("rejected recovery mutated state: %+v", stored)
			}
		})
	}
}

func TestHandoffRecoveryYieldsToReturningSource(t *testing.T) {
	ctx := context.Background()
	for _, next := range []Stage{Recovering, Committed} {
		t.Run(string(next), func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			r, move := testHandoff(t, s, source, target, TargetReady)
			id := r.Authority.Entity
			loseSourceMembership(t, s, source, true)
			if next == Committed {
				if _, err := s.Advance(ctx, target, id, move.ID, Recovering); err != nil {
					t.Fatal(err)
				}
			}
			replacement := testMember(source.Node, "west", "restarted")
			kv.before = func() {
				if err := s.Attach(ctx, replacement); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Advance(ctx, target, id, move.ID, next); !errors.Is(err, ErrFenced) {
				t.Fatalf("target crossed source registration fence: %v", err)
			}
			recovered, err := s.Recover(ctx, memberIdentity(replacement), id)
			if err != nil || recovered.Authority.Incarnation != replacement.Incarnation ||
				recovered.Authority.Epoch != r.Authority.Epoch+1 || recovered.Migration.Stage != Aborted {
				t.Fatalf("returning source failed to recover canonical authority: %+v %v", recovered, err)
			}
			if found, err := s.LookupReceipt(ctx, id, *move.Key); err != nil || found {
				t.Fatalf("losing recovery wrote a receipt: %v %v", found, err)
			}
		})
	}
}

func TestHandoffBatchFallbackAndUnavailableSourceProof(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	kv.batchError = authoritykv.ErrReadLimit
	r, move := testHandoff(t, s, source, target, TargetReady)
	if kv.pointReads == 0 {
		t.Fatal("large exact batch did not fall back to point reads")
	}
	loseSourceMembership(t, s, source, true)
	writes := kv.writes
	kv.batchError = authoritykv.ErrUnavailable
	if _, err := s.Advance(ctx, target, r.Authority.Entity, move.ID, Recovering); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("unknown source membership was treated as absent: %v", err)
	}
	if kv.writes != writes {
		t.Fatal("read failure allowed the target to attempt a write")
	}
	observed := storedRecord(t, s, r.Authority.Entity)
	if observed.Revision != r.Revision || observed.Migration.Stage != TargetReady {
		t.Fatalf("unavailable authority read changed persisted migration: %+v", observed)
	}
}

func TestObservedHandoffKeepsCanonicalFences(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	ready, _ := testHandoff(t, s, source, target, TargetReady)
	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	committing, err := s.AdvanceFrom(ctx, source, ready, Committing)
	if err != nil || committing.Migration.Stage != Committing {
		t.Fatalf("advance to Committing: %+v %v", committing.Migration, err)
	}
	assertReadCounts(t, kv, 1, 1)

	// A mismatched prefetch hint must neither transfer ownership to the
	// suggested target nor omit the canonical target member comparison.
	hint := *committing.Migration
	hint.Target = mesh.Identity{Node: "unrelated", Incarnation: "other"}
	committing.Migration = &hint
	committed, err := s.AdvanceFrom(ctx, source, committing, Committed)
	if err != nil || identity(committed.Authority) != target || committed.Migration.Stage != Committed ||
		committed.Authority.Epoch != committing.Authority.Epoch+1 || committed.Fencing == committing.Fencing {
		t.Fatalf("canonical target and fence not preserved: %+v %v", committed, err)
	}
	assertReadCounts(t, kv, 3, 2)

	stale := *committing.Migration
	stale.ID = "different-migration"
	committing.Migration = &stale
	if _, err := s.AdvanceFrom(ctx, source, committing, Committed); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale observed migration accepted: %v", err)
	}
	assertReadCounts(t, kv, 4, 2)
}
