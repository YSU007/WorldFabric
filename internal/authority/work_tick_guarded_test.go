package authority

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type fusedGuardStore struct {
	*fusedTickReads
	writes  int
	checks  []authoritykv.Check
	before  func()
	dropAck bool
}

func (kv *fusedGuardStore) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	kv.writes++
	kv.checks = slices.Clone(checks)
	if kv.before != nil {
		before := kv.before
		kv.before = nil
		before()
	}
	ok, revision, err := kv.Memory.TransactRevision(ctx, checks, writes)
	if kv.dropAck && ok && err == nil {
		kv.dropAck = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func fusedGuardFixture(t *testing.T, count int) (*Store, *WorkIndex, mesh.Identity, *fusedGuardStore, []Record) {
	t.Helper()
	ctx := context.Background()
	s, index, actor, base := tickWorkFixture(t, true)
	kv := &fusedGuardStore{fusedTickReads: &fusedTickReads{recordedTickWorkReads: base}}
	s.kv = kv
	records := make([]Record, count)
	for i := range records {
		records[i] = guardedMotionRow(t, s, actor, 2, "17", 0)
	}
	if _, _, _, err := index.ListForFusedTick(ctx, actor, true); err != nil {
		t.Fatal(err)
	}
	kv.writes, kv.point, kv.exact = 0, 0, nil
	return s, index, actor, kv, records
}

func readGuardedFused(t *testing.T, index *WorkIndex, actor mesh.Identity, guards []GuardedMotionCommand) (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
	t.Helper()
	ctx := context.Background()
	work, proof, stats, err := index.ListForGuardedFusedTick(ctx, actor, guards)
	if err != nil || proof == nil {
		t.Fatalf("work sample did not carry topology: %+v %v", stats, err)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("missing fenced motion writer: %v", err)
	}
	return work, writer, stats
}

func TestGuardedFusedTickCommitsAndReplaysWithoutExtraRead(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	s, index, owner, kv, rows := fusedGuardFixture(t, 2)
	guard := motionGuard(rows[0], "input", 2)
	guards := []GuardedMotionCommand{guard}
	sample, writer, stats := readGuardedFused(t, index, owner, guards)
	wantReads := []string{
		s.recordKey(rows[0].State.ID), s.recordKey(rows[1].State.ID), s.memberKey(owner.Node), s.topologyKey(),
		s.receiptKey(rows[0].State.ID, guard.Key.ID),
	}
	if !stats.FusionUsed || stats.CanonicalRequests != 0 || len(kv.fused) != 1 ||
		!slices.Equal(kv.fused[0], wantReads) || !writer.HasFusedGuardedProof(guard) {
		t.Fatalf("receipt was not covered by the mixed read: %+v %+v", stats, kv.fused)
	}
	next, err := writer.CommitGuardedFromFused(ctx, sample.Records, guards, now, time.Second)
	if err != nil || len(next) != 2 || kv.writes != 1 || len(kv.exact)+kv.point != 0 || len(kv.fused) != 1 {
		t.Fatalf("expected one CAS and no reads after sampling: %+v %v", next, err)
	}
	wantChecks := []authoritykv.Check{
		writer.memberCheck, writer.topologyCheck, {Key: wantReads[4]},
		{Key: wantReads[0], Revision: rows[0].Revision}, {Key: wantReads[1], Revision: rows[1].Revision},
	}
	if !reflect.DeepEqual(kv.checks, wantChecks) {
		t.Fatalf("incorrect command/motion fences: %+v", kv.checks)
	}
	for i, updated := range next {
		before := rows[i]
		wantPosition := []float64{4, 3}[i]
		if updated.Revision <= sample.Revision || updated.Revision != next[0].Revision ||
			updated.Authority != before.Authority || updated.Fencing != before.Fencing ||
			updated.State.Position.X != wantPosition || updated.State.ViewVersion != before.State.ViewVersion+1 ||
			updated.State.Version != before.State.Version+foundation.Version(2-i) {
			t.Fatalf("unexpected committed row: %+v", updated)
		}
	}
	receipt, found, err := kv.Memory.Get(ctx, wantReads[4])
	entry, decodeErr := readReceipt(receipt, guard.Command.Target, guard.Key.ID)
	if err != nil || decodeErr != nil || !found || receipt.Revision != next[0].Revision ||
		entry.Digest != guard.Key.Digest || entry.Version+1 != next[0].State.Version {
		t.Fatalf("receipt must describe the pre-motion operation at the same revision: %+v %v %v", entry, err, decodeErr)
	}

	replay, replayWriter, _ := readGuardedFused(t, index, owner, guards)
	if !replayWriter.HasFusedGuardedProof(guard) {
		t.Fatal("a present receipt is still exact proof")
	}
	for _, changed := range []GuardedMotionCommand{
		{Command: motionGuard(rows[0], guard.Key.ID, 3).Command, Key: guard.Key, Condition: guard.Condition},
		{Command: guard.Command, Key: guard.Key, Condition: entity.PublicUintCondition{Kind: "mover", Key: "hp"}},
		{Command: guard.Command, Key: commandKey(guard.Key.ID, "conflicting"), Condition: guard.Condition},
	} {
		guards[0] = changed
		if replayWriter.HasFusedGuardedProof(changed) {
			t.Fatal("changed intent reused proof")
		}
		if _, err := replayWriter.CommitGuardedFromFused(ctx, replay.Records, guards, now, time.Second); !errors.Is(err, ErrGuardedMotionProof) {
			t.Fatalf("changed intent reached receipt replay: %v", err)
		}
	}
	guards[0] = guard
	if _, err := replayWriter.CommitGuardedFromFused(ctx, replay.Records, guards, now, time.Second); !errors.Is(err, ErrGuardedMotionReplay) {
		t.Fatalf("matching receipt advanced a second tick: %v", err)
	}
	colliding := guard
	colliding.Key = commandKey(guard.Key.ID, "conflicting")
	collision, collisionWriter, _ := readGuardedFused(t, index, owner, []GuardedMotionCommand{colliding})
	if _, err := collisionWriter.CommitGuardedFromFused(ctx, collision.Records, []GuardedMotionCommand{colliding}, now, time.Second); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("fresh proof did not preserve digest conflict: %v", err)
	}
	if len(kv.fused) != 3 || len(kv.exact)+kv.point != 0 || kv.writes != 1 {
		t.Fatal("replay or conflict used an extra read or write")
	}
}

func TestGuardedFusedTickPreservesHotBudget(t *testing.T) {
	ctx := context.Background()
	for _, hot := range []int{maxFusedWorkHot - 8, maxFusedWorkHot - 1, maxFusedWorkHot, maxFusedWorkHot + 1} {
		t.Run(fmt.Sprint(hot), func(t *testing.T) {
			_, index, owner, kv, rows := fusedGuardFixture(t, hot)
			guards := make([]GuardedMotionCommand, MaxGuardedMotionCommands+1)
			for i := range guards {
				guards[i] = motionGuard(rows[i], "input", 2)
			}
			_, _, plain, err := index.ListForFusedTick(ctx, owner, true)
			if err != nil {
				t.Fatal(err)
			}
			_, writer, guarded := readGuardedFused(t, index, owner, guards)
			n := max(0, maxFusedWorkHot-hot)
			if guarded.FusionUsed != plain.FusionUsed {
				t.Fatal("changed plain fused coverage")
			}
			if plain.FusionUsed {
				if len(kv.fused) != 2 || len(kv.fused[0]) != hot+2 || len(kv.fused[1]) != hot+2+n ||
					len(kv.fused[1])+1 > authoritykv.MaxReadBatch ||
					!slices.Equal(kv.fused[0], kv.fused[1][:hot+2]) {
					t.Fatalf("changed existing mixed read budget: %+v", kv.fused)
				}
			} else if len(kv.fused) != 0 {
				t.Fatal("attempted above original fusion cap")
			}
			for i, guard := range guards {
				if writer.HasFusedGuardedProof(guard) != (i < n) {
					t.Fatalf("incorrect proof for guard %d at %d hot rows", i, hot)
				}
			}
		})
	}
}

func TestGuardedFusedTickRejectsRowsFromAnotherSample(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	_, index, owner, kv, rows := fusedGuardFixture(t, 2)
	guard := motionGuard(rows[0], "input", 2)
	sample, writer, _ := readGuardedFused(t, index, owner, []GuardedMotionCommand{guard})
	other, _, _, err := index.ListForFusedTick(ctx, owner, true)
	if err != nil || other.Revision != sample.Revision || other.Records[1].Revision != sample.Records[1].Revision {
		t.Fatalf("need a distinct sample of the same bytes: %v", err)
	}
	sample.Records[1] = other.Records[1]
	if _, err := writer.CommitGuardedFromFused(ctx, sample.Records, []GuardedMotionCommand{guard}, now, time.Second); !errors.Is(err, ErrGuardedMotionProof) ||
		kv.writes != 0 || len(kv.exact)+kv.point != 0 {
		t.Fatalf("accepted rows from different sample: %v", err)
	}
}

type fusedGuardReadOnly struct{ authoritykv.PrefixExactStore }

func TestGuardedFusedTickDropsUnusableProofs(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, test := range []string{"unpredicted target", "removed marker", "coverage miss", "read limit", "unsupported", "canonical missing", "condition", "member mismatch"} {
		t.Run(test, func(t *testing.T) {
			s, index, owner, kv, rows := fusedGuardFixture(t, 2)
			guard := motionGuard(rows[0], "input", 2)
			var wantError error
			switch test {
			case "unpredicted target":
				guard.Command.Target = 9999
			case "removed marker":
				if _, err := s.Commit(ctx, owner, rows[0], Update{State: rows[0].State, Deleted: true}); err != nil {
					t.Fatal(err)
				}
			case "coverage miss":
				guardedMotionRow(t, s, owner, 2, "17", 0)
			case "read limit":
				kv.limit = authoritykv.ErrReadLimit
			case "unsupported":
				s.kv = fusedGuardReadOnly{kv}
			case "canonical missing":
				kv.omit, wantError = s.recordKey(rows[0].State.ID), ErrWorkIndexSchema
			case "condition":
				guard.Condition.Key = "missing"
			case "member mismatch":
				member := testMember("worker", "cell", "replacement")
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
			}
			kv.writes, kv.point, kv.exact = 0, 0, nil
			guards := []GuardedMotionCommand{guard}
			work, proof, stats, err := index.ListForGuardedFusedTick(ctx, owner, guards)
			if !errors.Is(err, wantError) {
				t.Fatalf("sample err=%v, want %v", err, wantError)
			}
			if wantError != nil {
				if proof != nil || kv.writes != 0 || stats.FusionUsed {
					t.Fatal("corrupt snapshot attached a proof")
				}
				return
			}
			if proof == nil {
				t.Fatal("lost normal topology proof")
			}
			if test == "coverage miss" && !stats.FusionMiss || test == "read limit" && !stats.FusionLimited {
				t.Fatalf("expected intentional fallback: %+v", stats)
			}
			if test == "unsupported" && (!stats.FusionUsed || len(kv.fused[0]) != 4) {
				t.Fatal("read-only backend sampled unnecessary receipts")
			}
			_, writer, err := proof.Topology(ctx, true)
			if test == "member mismatch" && (writer != nil || !errors.Is(err, ErrFenced)) {
				t.Fatalf("stale member obtained a writer: %+v %v", writer, err)
			}
			if writer.HasFusedGuardedProof(guard) {
				t.Fatal("accepted unusable receipt proof")
			}
			reads, points := len(kv.exact), kv.point
			_, err = writer.CommitGuardedFromFused(ctx, work.Records, guards, now, time.Second)
			if !errors.Is(err, ErrGuardedMotionProof) || kv.writes != 0 || len(kv.exact) != reads || kv.point != points {
				t.Fatalf("invalid proof caused a write or extra reads: %v", err)
			}
		})
	}
}

func TestGuardedFusedTickFencesConcurrentChange(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, test := range []string{"topology freeze", "receipt", "unknown reply"} {
		t.Run(test, func(t *testing.T) {
			s, index, owner, kv, rows := fusedGuardFixture(t, 2)
			guard := motionGuard(rows[0], "input", 2)
			guards := []GuardedMotionCommand{guard}
			work, writer, _ := readGuardedFused(t, index, owner, guards)
			if !writer.HasFusedGuardedProof(guard) {
				t.Fatal("missing original receipt proof")
			}
			var want error
			switch test {
			case "topology freeze":
				want = ErrFenced
				topology, err := s.Topology(ctx)
				if err != nil {
					t.Fatal(err)
				}
				freeze, err := s.geometryAdmission(topology, &topologyAdmission{ChangeID: "freeze", FrozenCells: []foundation.CellID{rows[0].Authority.Cell}})
				if err != nil {
					t.Fatal(err)
				}
				kv.before = func() {
					ok, _, err := kv.Memory.TransactRevision(ctx, nil, []authoritykv.Write{freeze})
					if !ok || err != nil {
						t.Fatal(ok, err)
					}
				}
			case "receipt":
				want = ErrConflict
				kv.before = func() {
					receipt, err := completeReceipt(authoritykv.Write{Key: s.receiptKey(rows[0].State.ID, guard.Key.ID)}, guard.Key, rows[0], Applied, &guard.Command)
					if err != nil {
						t.Fatal(err)
					}
					ok, _, err := kv.Memory.TransactRevision(ctx, nil, []authoritykv.Write{receipt})
					if !ok || err != nil {
						t.Fatal(ok, err)
					}
				}
			case "unknown reply":
				want, kv.dropAck = authoritykv.ErrResultUnknown, true
			}
			kv.point, kv.exact = 0, nil
			got, err := writer.CommitGuardedFromFused(ctx, work.Records, guards, now, time.Second)
			if !errors.Is(err, want) || got != nil || kv.writes != 1 || len(kv.exact) != 0 {
				t.Fatalf("CAS classification changed: %+v %v", got, err)
			}
			if test == "unknown reply" {
				if kv.point != 0 {
					t.Fatal("performed a second read on unknown outcome")
				}
				actual := storedRecord(t, s, rows[0].State.ID)
				if actual.State.Position.X != 4 || actual.State.Version != rows[0].State.Version+2 {
					t.Fatalf("unknown committed motion advanced incorrectly: %+v", actual)
				}
				current, retry, _ := readGuardedFused(t, index, owner, guards)
				if _, err := retry.CommitGuardedFromFused(ctx, current.Records, guards, now, time.Second); !errors.Is(err, ErrGuardedMotionReplay) || kv.writes != 1 {
					t.Fatalf("original ID did not reconcile unknown outcome: %v", err)
				}
			} else {
				for _, row := range rows {
					if got := storedRecord(t, s, row.State.ID); !reflect.DeepEqual(row, got) {
						t.Fatalf("fenced transaction changed a row: %+v", got)
					}
				}
			}
		})
	}
}
