package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestCreateReturnsCandidateAfterAmbiguousAllocation(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("allocation had to commit before simulating reply loss: %v, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	candidate, err := s.Create(ctx, source, entity.Spec{Kind: "npc"})
	if candidate.Authority.Entity == 0 || candidate.Fencing == "" || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous candidate = %+v, %v", candidate, err)
	}
	existing, err := s.Get(ctx, candidate.Authority.Entity)
	if err != nil || existing.Fencing != candidate.Fencing || existing.Revision <= 0 {
		t.Fatalf("verify committed candidate = %+v, %v", existing, err)
	}
	next := createTestEntity(t, s, source)
	if next.Authority.Entity != existing.Authority.Entity+1 {
		t.Fatalf("sequence after recovered response = %d, prior %d", next.Authority.Entity, existing.Authority.Entity)
	}
}

func TestFencedCommandsAndReceipts(t *testing.T) {
	ctx := context.Background()
	s, source, _ := setup(t, authoritykv.NewMemory())
	r := createTestEntity(t, s, source)
	id := r.Authority.Entity
	key := commandKey("c-1", "advance")
	next := Update{State: moving(r.State, 2), Key: &key}
	updated, err := s.Commit(ctx, source, r, next)
	if err != nil || updated.State.Position.X != 2 || updated.Revision <= r.Revision {
		t.Fatalf("state commit = %+v, %v", updated, err)
	}
	duplicate, err := s.Commit(ctx, source, r, next)
	if err != nil || duplicate.Revision != updated.Revision || duplicate.State.Version != updated.State.Version {
		t.Fatalf("duplicate did not reuse committed outcome: %+v, %v", duplicate, err)
	}
	other := commandKey(key.ID, "different payload")
	if _, err := s.LookupReceipt(ctx, id, other); !errors.Is(err, ErrConflict) {
		t.Fatalf("reused command key with different contents: %v", err)
	}
	if _, err := s.Commit(ctx, source, r, Update{State: r.State}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale state revision: %v", err)
	}
	forged := updated
	forged.Fencing = r.Fencing + "-wrong"
	if _, err := s.Commit(ctx, source, forged, Update{State: updated.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("forged fence: %v", err)
	}
	deleteKey := commandKey("delete", "despawn")
	deleted, err := s.Commit(ctx, source, updated, Update{State: updated.State, Deleted: true, Key: &deleteKey})
	if err != nil || !deleted.Deleted {
		t.Fatalf("delete = %+v, %v", deleted, err)
	}
	stored, err := s.Get(ctx, id)
	if err != nil || !stored.Deleted || stored.Authority != r.Authority {
		t.Fatalf("tombstone = %+v, %v", stored, err)
	}
	if found, err := s.LookupReceipt(ctx, id, deleteKey); err != nil || !found {
		t.Fatalf("delete receipt = %v, %v", found, err)
	}
}

func TestConcurrentCommitSelectsOneRevision(t *testing.T) {
	ctx := context.Background()
	s, source, _ := setup(t, authoritykv.NewMemory())
	r := createTestEntity(t, s, source)
	start := make(chan struct{})
	type outcome struct {
		key CommandKey
		err error
	}
	results := make(chan outcome, 2)
	for i, name := range []string{"first", "second"} {
		go func() {
			<-start
			key := commandKey(name, name)
			_, err := s.Commit(ctx, source, r, Update{State: moving(r.State, float64(i+2)), Key: &key})
			results <- outcome{key, err}
		}()
	}
	close(start)
	var successes int
	for range 2 {
		result := <-results
		found, err := s.LookupReceipt(ctx, r.Authority.Entity, result.key)
		if err != nil || found != (result.err == nil) {
			t.Fatalf("receipt = %v, %v for commit %v", found, err, result.err)
		}
		if result.err == nil {
			successes++
		} else if !errors.Is(result.err, ErrConflict) {
			t.Fatal(result.err)
		}
	}
	current, err := s.Get(ctx, r.Authority.Entity)
	if err != nil || successes != 1 || current.State.Version != r.State.Version+1 {
		t.Fatalf("current state = %+v, %v with %d successful writes", current, err, successes)
	}
}

func TestMemberReplacementFencesInFlightCommit(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	r := createTestEntity(t, s, source)
	restarted := testMember(source.Node, "west", "boot-new")
	kv.arm(func() {
		if err := s.Attach(ctx, restarted); err != nil {
			t.Fatal(err)
		}
	}, nil)
	key := commandKey("old", "advance")
	if _, err := s.Commit(ctx, source, r, Update{State: moving(r.State, 2), Key: &key}); !errors.Is(err, ErrFenced) {
		t.Fatalf("in-flight Commit from old member: %v", err)
	}
	if hit, err := s.LookupReceipt(ctx, r.Authority.Entity, key); err != nil || hit {
		t.Fatalf("fenced command receipt = %v, %v", hit, err)
	}
	recovered, err := s.Recover(ctx, memberIdentity(restarted), r.Authority.Entity)
	if err != nil || recovered.Authority.Epoch != r.Authority.Epoch+1 ||
		recovered.Fencing == r.Fencing || recovered.State.Position != r.State.Position {
		t.Fatalf("recover after stale write = %+v, %v", recovered, err)
	}
	if err := s.Attach(ctx, testMember(source.Node, "west", source.Incarnation)); !errors.Is(err, ErrFenced) {
		t.Fatalf("old incarnation rejoin: %v", err)
	}
}

func TestCommitRejectsStaleAndInvalidState(t *testing.T) {
	ctx := context.Background()
	s, source, _ := setup(t, authoritykv.NewMemory())
	r := createTestEntity(t, s, source)
	for _, invalid := range []entity.Snapshot{
		{}, {ID: r.State.ID, Spec: r.State.Spec, Version: 2, ViewVersion: 3},
		{ID: r.State.ID, Spec: r.State.Spec, Version: 4, ViewVersion: 5},
	} {
		if _, err := s.Commit(ctx, source, r, Update{State: invalid}); !errors.Is(err, ErrConflict) {
			t.Fatalf("invalid state commit: %v", err)
		}
	}
	withoutVersion := r.State
	withoutVersion.Position.X++
	if _, err := s.Commit(ctx, source, r, Update{State: withoutVersion}); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed state with same version: %v", err)
	}
	privateOnly := r.State
	privateOnly.Version++
	privateOnly.Position.X++
	if _, err := s.Commit(ctx, source, r, Update{State: privateOnly}); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed public projection with same version: %v", err)
	}
}

func setup(t *testing.T, kv authoritykv.Store) (*Store, mesh.Identity, mesh.Identity) {
	t.Helper()
	s, err := New(kv, "test/world")
	if err != nil {
		t.Fatal(err)
	}
	source := testMember("one", "west", "boot-a")
	target := testMember("two", "east", "boot-b")
	for _, member := range []mesh.Member{source, target} {
		if err := s.Attach(context.Background(), member); err != nil {
			t.Fatal(err)
		}
	}
	return s, memberIdentity(source), memberIdentity(target)
}

func testMember(node foundation.NodeID, cell foundation.CellID, incarnation string) mesh.Member {
	return mesh.Member{Node: node, Cell: cell, Incarnation: incarnation, Endpoint: "http://127.0.0.1:8180"}
}

func createTestEntity(t *testing.T, s *Store, source mesh.Identity) Record {
	t.Helper()
	r, err := s.Create(context.Background(), source, entity.Spec{
		Kind: "npc", Position: foundation.Vec2{X: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func moving(old entity.Snapshot, x float64) entity.Snapshot {
	old.Position.X = x
	old.Version++
	old.ViewVersion++
	return old
}

func commandKey(id, payload string) CommandKey {
	digest := sha256.Sum256([]byte(payload))
	return CommandKey{ID: id, Digest: hex.EncodeToString(digest[:])}
}

func addTimer(t *testing.T, s *Store, actor mesh.Identity, r Record) Record {
	t.Helper()
	timer := Timer{ID: "march", At: time.Unix(920, 0), Command: entity.Command{
		Kind: entity.Move, Target: r.Authority.Entity, Vector: foundation.Vec2{X: 12},
	}}
	next, err := s.Commit(context.Background(), actor, r, Update{State: r.State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// testKV runs one hook immediately before or after a linearizable transaction.
type testKV struct {
	authoritykv.Store
	mu     sync.Mutex
	before func()
	after  func(bool, error) (bool, error)
}

func (k *testKV) arm(before func(), after func(bool, error) (bool, error)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.before, k.after = before, after
}

func (k *testKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	k.mu.Lock()
	before, after := k.before, k.after
	k.before, k.after = nil, nil
	k.mu.Unlock()
	if before != nil {
		before()
	}
	ok, err := k.Store.Transact(ctx, checks, writes)
	if after != nil {
		return after(ok, err)
	}
	return ok, err
}
