package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestResolveCommandAndCommitUseFencedExactReads(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	start := createTestEntity(t, s, source)
	id := start.Authority.Entity
	key := commandKey("standard", "velocity")
	current, replayed, err := s.ResolveCommand(ctx, id, key)
	if err != nil || replayed || current.Revision != start.Revision {
		t.Fatalf("pending command = revision %d replay %t error %v", current.Revision, replayed, err)
	}

	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	move := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 5}}
	actor, err := entity.Restore(current.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := actor.Apply(move); err != nil {
		t.Fatal(err)
	}
	update := Update{State: actor.Snapshot(), Key: &key, Effect: &move}
	applied, err := s.Commit(ctx, source, current, update)
	if err != nil || applied.Revision <= current.Revision || applied.State.Velocity != move.Vector {
		t.Fatalf("commit revision %d state %+v error %v", applied.Revision, applied.State, err)
	}
	assertReadCounts(t, kv, 1, 1)
	current, replayed, err = s.ResolveCommand(ctx, id, key)
	if err != nil || !replayed || current.Revision != applied.Revision {
		t.Fatalf("replay = revision %d replay %t error %v", current.Revision, replayed, err)
	}
	assertReadCounts(t, kv, 2, 1)
	if _, _, err := s.ResolveCommand(ctx, id, commandKey(key.ID, "different")); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("operation ID collision should be fenced: %v", err)
	}

	kv.batchError = authoritykv.ErrReadLimit
	legacy, replayed, err := s.ResolveCommand(ctx, id, key)
	if err != nil || !replayed || legacy.Revision != applied.Revision {
		t.Fatalf("point fallback = revision %d replay %t error %v", legacy.Revision, replayed, err)
	}
	fallback, err := s.Commit(ctx, source, applied, Update{State: applied.State})
	if err != nil || fallback.Revision <= applied.Revision {
		t.Fatalf("point fallback commit = revision %d error %v", fallback.Revision, err)
	}
}
