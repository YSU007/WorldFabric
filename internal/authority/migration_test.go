package authority

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

func TestMigrationStagesReceiptAndAmbiguousCommit(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, target := setup(t, kv)
	events := s.EnableLifecycleEvents()
	r := addTimer(t, s, source, createTestEntity(t, s, source))
	id := r.Authority.Entity
	key := commandKey("timer/march", "march payload")
	request := transfer(r, target, "move")
	request.Key, request.Timers = &key, []Timer{}
	request.Effect = &entity.Command{Target: id, Kind: entity.Move, Vector: request.Destination.Position}
	current, err := s.Begin(ctx, source, r, request)
	if err != nil || current.Migration == nil || current.Migration.Stage != Preparing ||
		current.Migration.StartedAt.IsZero() || len(current.Timers) != 1 {
		t.Fatalf("begin = %+v, %v", current, err)
	}
	duplicate, err := s.Begin(ctx, source, r, request)
	if err != nil || duplicate.Revision != current.Revision {
		t.Fatalf("duplicate begin = %+v, %v", duplicate, err)
	}
	conflicting := request
	conflicting.Destination.Position.X++
	if _, err := s.Begin(ctx, source, r, conflicting); !errors.Is(err, ErrConflict) {
		t.Fatalf("same migration ID with different destination: %v", err)
	}
	if _, err := s.Commit(ctx, source, current, Update{State: current.State}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("write after accepted Begin: %v", err)
	}
	if _, err := s.Advance(ctx, source, id, request.ID, Committed); !errors.Is(err, ErrConflict) {
		t.Fatalf("unprepared commit: %v", err)
	}
	if _, err := s.Advance(ctx, target, id, request.ID, TargetReady); !errors.Is(err, ErrConflict) {
		t.Fatalf("out-of-order ready: %v", err)
	}
	if hit, err := s.LookupReceipt(ctx, id, key); err != nil || hit {
		t.Fatalf("premature receipt = %v, %v", hit, err)
	}

	advance(t, s, source, id, request.ID, Frozen)
	advance(t, s, source, id, request.ID, Transferring)
	if _, err := s.Advance(ctx, source, id, request.ID, TargetReady); !errors.Is(err, ErrFenced) {
		t.Fatalf("source ready impersonation: %v", err)
	}
	advance(t, s, target, id, request.ID, TargetReady)
	if _, err := s.Advance(ctx, source, id, request.ID, Aborted); !errors.Is(err, ErrConflict) {
		t.Fatalf("abort with a current ready target: %v", err)
	}
	advance(t, s, source, id, request.ID, Committing)
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("expected successful write before discarding acknowledgement: %v, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	if _, err := s.Advance(ctx, target, id, request.ID, Committed); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost commit acknowledgement has to surface: %v", err)
	}
	final, err := s.Get(ctx, id)
	if err != nil || identity(final.Authority) != target || final.Authority.Epoch != r.Authority.Epoch+1 ||
		final.Fencing == r.Fencing || final.State.Position != request.Destination.Position || len(final.Timers) != 0 ||
		final.Migration == nil || final.Migration.Stage != Committed {
		t.Fatalf("lookup after ambiguous commit = %+v, %v", final, err)
	}
	if hit, err := s.LookupReceipt(ctx, id, key); err != nil || !hit {
		t.Fatalf("migration receipt = %v, %v", hit, err)
	}
	revision, err := s.ReplayJournal(ctx, 0, func(entry JournalEntry) error {
		if entry.ID != key.ID || entry.Owner != target.Node || entry.Epoch != final.Authority.Epoch ||
			entry.Outcome != Applied || entry.Effect == nil || entry.Effect.Vector != request.Destination.Position {
			t.Fatalf("handoff journal entry=%+v", entry)
		}
		return nil
	})
	if err != nil || revision != final.Revision {
		t.Fatalf("handoff journal cursor=%d error=%v", revision, err)
	}
	retry := advance(t, s, source, id, request.ID, Committed)
	if retry.Revision != final.Revision || retry.Fencing != final.Fencing {
		t.Fatalf("second commit changed stored result: %+v", retry)
	}
	if committed, aborted := s.HandoffOutcomeCounts(); committed != 0 || aborted != 0 {
		t.Fatalf("an uncertain reply or its replay created a terminal sample: %d %d", committed, aborted)
	}
	if _, err := s.Commit(ctx, source, r, Update{State: r.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("source write after handoff: %v", err)
	}
	forwarding := advance(t, s, target, id, request.ID, Forwarding)
	if _, err := s.Commit(ctx, target, forwarding, Update{State: moving(forwarding.State, 13)}); err != nil {
		t.Fatalf("target write after activation: %v", err)
	}

	page := events.Read(runtimeevents.Cursor{}, runtimeevents.MaxPage, runtimeevents.Filter{Entity: id, Type: runtimeevents.HandoffStage})
	want := []Stage{Preparing, Frozen, Transferring, TargetReady, Committing, Forwarding}
	if len(page.Events) != len(want) || !page.Dropped || page.Next.Dropped != 1 {
		t.Fatalf("expected only acknowledged transitions and one ambiguous result: %+v", page)
	}
	var previousSequence uint64
	for i, event := range page.Events {
		if event.Stage != string(want[i]) || event.OperationID != key.ID || event.MigrationID != request.ID ||
			event.Sequence <= previousSequence || event.At.IsZero() {
			t.Fatalf("stage %d: %+v, want %s", i, event, want[i])
		}
		previousSequence = event.Sequence
	}
}

func TestTargetRetirementBlocksHandoffCommit(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, target := setup(t, kv)
	r := createTestEntity(t, s, source)
	id := r.Authority.Entity
	request := transfer(r, target, "move")
	if _, err := s.Begin(ctx, source, r, request); err != nil {
		t.Fatal(err)
	}
	advance(t, s, source, id, request.ID, Frozen)
	advance(t, s, source, id, request.ID, Transferring)
	advance(t, s, target, id, request.ID, TargetReady)
	kv.arm(func() {
		if err := s.Detach(ctx, target); err != nil {
			t.Fatal(err)
		}
	}, nil)
	if _, err := s.Advance(ctx, source, id, request.ID, Committed); !errors.Is(err, ErrFenced) {
		t.Fatalf("commit with target retired during transaction: %v", err)
	}
	current := advance(t, s, source, id, request.ID, Aborted)
	if current.Authority != r.Authority || current.Fencing != r.Fencing || current.State.Position != r.State.Position {
		t.Fatalf("failed handoff changed authoritative state: %+v", current)
	}
	if _, err := s.Commit(ctx, source, current, Update{State: moving(current.State, 2)}); err != nil {
		t.Fatalf("source unable to write after CAS abort: %v", err)
	}
}

func TestCoordinatorUnavailableDoesNotUnfreezeReadyEntity(t *testing.T) {
	ctx := context.Background()
	kv := &unavailableKV{Store: authoritykv.NewMemory()}
	s, source, target := setup(t, kv)
	r := createTestEntity(t, s, source)
	id := r.Authority.Entity
	request := transfer(r, target, "network-cut")
	if _, err := s.Begin(ctx, source, r, request); err != nil {
		t.Fatal(err)
	}
	advance(t, s, source, id, request.ID, Frozen)
	advance(t, s, source, id, request.ID, Transferring)
	ready := advance(t, s, target, id, request.ID, TargetReady)

	kv.unavailable.Store(true)
	if _, err := s.Advance(ctx, source, id, request.ID, Committed); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("commit during partition: %v", err)
	}
	if _, err := s.Commit(ctx, source, ready, Update{State: moving(ready.State, 2)}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("source thawed after coordinator unavailability: %v", err)
	}
	frozen, err := s.Get(ctx, id)
	if err != nil || frozen.Migration.Stage != TargetReady || frozen.Revision != ready.Revision {
		t.Fatalf("unavailable coordinator advanced state: %+v, %v", frozen, err)
	}

	kv.unavailable.Store(false)
	done := advance(t, s, target, id, request.ID, Committed)
	if identity(done.Authority) != target || done.State.Position != request.Destination.Position {
		t.Fatalf("target cannot complete handoff after connectivity returns: %+v", done)
	}
}

func TestRestartedTargetRecoversCommittedStateAndTimers(t *testing.T) {
	ctx := context.Background()
	s, source, target := setup(t, authoritykv.NewMemory())
	r := addTimer(t, s, source, createTestEntity(t, s, source))
	id := r.Authority.Entity
	request := transfer(r, target, "target-crash")
	if _, err := s.Begin(ctx, source, r, request); err != nil {
		t.Fatal(err)
	}
	advance(t, s, source, id, request.ID, Frozen)
	advance(t, s, source, id, request.ID, Transferring)
	advance(t, s, target, id, request.ID, TargetReady)
	committed := advance(t, s, target, id, request.ID, Committed)

	restarted := testMember(target.Node, "east", "boot-b2")
	if err := s.Attach(ctx, restarted); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, target, committed, Update{State: committed.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale target incarnation wrote after replacement: %v", err)
	}
	current, err := s.Recover(ctx, memberIdentity(restarted), id)
	if err != nil || current.Authority.Epoch != committed.Authority.Epoch+1 ||
		current.Fencing == committed.Fencing || current.State.Position != request.Destination.Position ||
		current.Migration.Stage != Committed || len(current.Timers) != 1 {
		t.Fatalf("target recovery = %+v, %v", current, err)
	}
	if _, err := s.Commit(ctx, memberIdentity(restarted), current, Update{State: current.State, Timers: current.Timers}); err != nil {
		t.Fatalf("recovered target can't write: %v", err)
	}
}

type unavailableKV struct {
	authoritykv.Store
	unavailable atomic.Bool
}

func (k *unavailableKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if k.unavailable.Load() {
		return false, authoritykv.ErrUnavailable
	}
	return k.Store.Transact(ctx, checks, writes)
}

func TestSourceRecoveryKeepsFrozenStateAndTimer(t *testing.T) {
	ctx := context.Background()
	s, source, target := setup(t, authoritykv.NewMemory())
	r := addTimer(t, s, source, createTestEntity(t, s, source))
	id := r.Authority.Entity
	request := transfer(r, target, "source-crash")
	if _, err := s.Begin(ctx, source, r, request); err != nil {
		t.Fatal(err)
	}
	advance(t, s, source, id, request.ID, Frozen)
	advance(t, s, source, id, request.ID, Transferring)
	advance(t, s, target, id, request.ID, TargetReady)

	sourceRestart := testMember(source.Node, "west", "boot-a2")
	if err := s.Attach(ctx, sourceRestart); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Advance(ctx, target, id, request.ID, Committed); !errors.Is(err, ErrFenced) {
		t.Fatalf("target committed with fenced source: %v", err)
	}
	recovered, err := s.Recover(ctx, memberIdentity(sourceRestart), id)
	if err != nil || recovered.Migration == nil || recovered.Migration.Stage != Aborted ||
		recovered.Authority.Epoch != r.Authority.Epoch+1 || recovered.State.Version != r.State.Version ||
		len(recovered.Timers) != 1 || !recovered.Timers[0].At.Equal(r.Timers[0].At) {
		t.Fatalf("source recovery = %+v, %v", recovered, err)
	}
	outcome := wantMigrationEvidence(t, s, HandoffRef{Entity: id, ID: request.ID}, Aborted, "terminal_stamp")
	if outcome.Revision != recovered.Revision {
		t.Fatalf("recovery did not persist the abort outcome with the replacement authority: %+v", outcome)
	}
	duplicate, err := s.Recover(ctx, memberIdentity(sourceRestart), id)
	if err != nil || duplicate.Revision != recovered.Revision || duplicate.Fencing != recovered.Fencing {
		t.Fatalf("duplicate recovery changed authority: %+v, %v", duplicate, err)
	}
	if _, err := s.Recover(ctx, target, id); !errors.Is(err, ErrFenced) {
		t.Fatalf("cross-node recovery without migration: %v", err)
	}
}

func TestConcurrentMigrationAndMigrationIDReuse(t *testing.T) {
	ctx := context.Background()
	s, source, target := setup(t, authoritykv.NewMemory())
	r := createTestEntity(t, s, source)
	id := r.Authority.Entity
	start, results := make(chan struct{}), make(chan error, 2)
	for _, name := range []string{"first", "second"} {
		go func() {
			<-start
			_, err := s.Begin(ctx, source, r, transfer(r, target, name))
			results <- err
		}()
	}
	close(start)
	a, b := <-results, <-results
	if (a == nil) == (b == nil) || (a != nil && !errors.Is(a, ErrConflict)) || (b != nil && !errors.Is(b, ErrConflict)) {
		t.Fatalf("concurrent begin outcomes = %v, %v", a, b)
	}
	current, err := s.Get(ctx, id)
	if err != nil || current.Migration == nil {
		t.Fatalf("persisted migration = %+v, %v", current, err)
	}
	priorID := current.Migration.ID
	current = advance(t, s, source, id, priorID, Aborted)
	request := transfer(current, target, "replacement")
	if _, err := s.Begin(ctx, source, current, request); err != nil {
		t.Fatal(err)
	}
	current = advance(t, s, source, id, request.ID, Aborted)
	if _, err := s.Begin(ctx, source, current, transfer(current, target, priorID)); !errors.Is(err, ErrConflict) {
		t.Fatalf("historical migration ID reused: %v", err)
	}
}

func transfer(r Record, target mesh.Identity, id string) Migration {
	return Migration{ID: id, Target: target, TargetCell: "east", GeometryVersion: 1, Destination: moving(r.State, 12)}
}

func advance(t *testing.T, s *Store, actor mesh.Identity, id foundation.EntityID, migrationID string, next Stage) Record {
	t.Helper()
	r, err := s.Advance(context.Background(), actor, id, migrationID, next)
	if err != nil || r.Migration == nil || r.Migration.Stage != next {
		t.Fatalf("advance to %s = %+v, %v", next, r, err)
	}
	return r
}
