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

func TestCommitVelocityUsesOneReadAndKeepsNoOpReceipt(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	start := addTimer(t, s, owner, createAt(t, s, owner, 2))
	id := start.Authority.Entity
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 5},
		ExpectedVersion: start.State.Version, ExpectedViewVersion: start.State.ViewVersion}
	key := commandKey("velocity", "first velocity")
	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	moved, replayed, err := s.CommitVelocity(ctx, owner, start, key, command)
	if err != nil || replayed || moved.Revision <= start.Revision || moved.State.Version != start.State.Version+1 ||
		moved.State.ViewVersion != start.State.ViewVersion || moved.State.Velocity != command.Vector ||
		moved.State.Position != start.State.Position || !reflect.DeepEqual(moved.Timers, start.Timers) {
		t.Fatalf("velocity = %+v replayed=%t err=%v", moved, replayed, err)
	}
	assertReadCounts(t, kv, 1, 1)

	oldRoute := start
	oldRoute.Authority.Endpoint = "http://different.invalid"
	noOp := command
	noOp.ExpectedVersion = moved.State.Version
	noOpKey := commandKey("same-velocity", "same velocity")
	echoed, replayed, err := s.CommitVelocity(ctx, owner, oldRoute, noOpKey, noOp)
	if err != nil || replayed || echoed.Revision <= moved.Revision || !reflect.DeepEqual(echoed.State, moved.State) {
		t.Fatalf("same velocity = %+v replayed=%t err=%v", echoed, replayed, err)
	}
	assertReadCounts(t, kv, 2, 2)

	// Duplicate wins even after its earlier optimistic version has expired.
	repeated, replayed, err := s.CommitVelocity(ctx, owner, start, key, command)
	if err != nil || !replayed || repeated.Revision != echoed.Revision {
		t.Fatalf("replay = %+v replayed=%t err=%v", repeated, replayed, err)
	}
	assertReadCounts(t, kv, 3, 2)
	if _, _, err := s.CommitVelocity(ctx, owner, start, commandKey(key.ID, "different"), command); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("payload collision: %v", err)
	}
	var entries []JournalEntry
	if _, err := s.ReplayJournal(ctx, 0, func(entry JournalEntry) error {
		entries = append(entries, entry)
		return nil
	}); err != nil || len(entries) != 2 {
		t.Fatalf("journal = %+v, %v", entries, err)
	}
	for i, expected := range []entity.Command{command, noOp} {
		entry := entries[i]
		if entry.Effect == nil || !reflect.DeepEqual(*entry.Effect, expected) ||
			entry.Outcome != Applied || entry.Version != moved.State.Version || entry.ViewVersion != moved.State.ViewVersion {
			t.Fatalf("journal effect = %+v", entry)
		}
	}
}

func TestCommitVelocityRetriesOnlyKnownCompareFailure(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	start := createAt(t, s, owner, 2)
	id := start.Authority.Entity
	row, found, err := kv.Memory.Get(ctx, s.recordKey(id))
	if err != nil || !found {
		t.Fatalf("read fixture: found=%t err=%v", found, err)
	}
	kv.before = func() {
		applied, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: row.Key, Data: row.Data}})
		if err != nil || !applied {
			t.Fatalf("competing write: applied=%t err=%v", applied, err)
		}
	}
	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 5}}
	next, replayed, err := s.CommitVelocity(ctx, owner, start, commandKey("retry", "first"), command)
	if err != nil || replayed || next.State.Version != start.State.Version+1 {
		t.Fatalf("retry = %+v replayed=%t err=%v", next, replayed, err)
	}
	assertReadCountsWithPoints(t, kv, 2, 1, 2)

	key := commandKey("lost-result", "second")
	command.Vector.X = 6
	kv.after = func(applied bool, revision int64, err error) (bool, int64, error) {
		if err != nil || !applied || revision <= next.Revision {
			t.Fatalf("lost result did not commit: applied=%t revision=%d err=%v", applied, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	if _, _, err := s.CommitVelocity(ctx, owner, next, key, command); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown result = %v", err)
	}
	assertReadCountsWithPoints(t, kv, 3, 1, 3)
	got, replayed, err := s.CommitVelocity(ctx, owner, next, key, command)
	if err != nil || !replayed || got.State.Version != next.State.Version+1 || got.State.Velocity != command.Vector {
		t.Fatalf("replayed unknown result = %+v replayed=%t err=%v", got, replayed, err)
	}
	assertReadCountsWithPoints(t, kv, 4, 1, 3)
}

func TestCommitVelocityPreservesRouteVersionAndHandoffPrecedence(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, target := setupTopology(t, kv)
	start := createAt(t, s, owner, 2)
	id := start.Authority.Entity
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 5}}
	appliedKey := commandKey("before-handoff", "first")
	start, _, err := s.CommitVelocity(ctx, owner, start, appliedKey, command)
	if err != nil {
		t.Fatal(err)
	}
	move := Migration{ID: "velocity-handoff", Target: target, TargetCell: "east", GeometryVersion: 1, Destination: moving(start.State, 12)}
	frozen, err := s.Begin(ctx, owner, start, move)
	if err != nil {
		t.Fatal(err)
	}
	command.ExpectedVersion = frozen.State.Version + 1
	pending := commandKey("while-frozen", "second")
	if _, _, err := s.CommitVelocity(ctx, owner, frozen, pending, command); !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("optimistic precondition must precede frozen: %v", err)
	}
	command.ExpectedVersion = frozen.State.Version
	if _, _, err := s.CommitVelocity(ctx, owner, frozen, pending, command); !errors.Is(err, ErrFrozen) {
		t.Fatalf("in-progress migration = %v", err)
	}
	for _, stage := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed} {
		caller := owner
		if stage == TargetReady {
			caller = target
		}
		if _, err := s.Advance(ctx, caller, id, move.ID, stage); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := s.CommitVelocity(ctx, owner, frozen, pending, command); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("old owner with expired optimistic version = %v", err)
	}
	// Check the sequential read fallback on a durable replay with a stale route.
	kv.batchError = authoritykv.ErrReadLimit
	got, replayed, err := s.CommitVelocity(ctx, owner, frozen, appliedKey, command)
	if err != nil || !replayed || got.Authority.Node != target.Node || got.Authority.Epoch != start.Authority.Epoch+1 {
		t.Fatalf("migrated replay = %+v replayed=%t err=%v", got, replayed, err)
	}
	tombstone, err := s.Commit(ctx, target, got, Update{State: got.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	got, replayed, err = s.CommitVelocity(ctx, owner, frozen, appliedKey, command)
	if err != nil || !replayed || !got.Deleted || got.Revision != tombstone.Revision {
		t.Fatalf("deleted replay = %+v replayed=%t err=%v", got, replayed, err)
	}
}

func TestCommitVelocityFencesMemberReplacementDuringCAS(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	start := createAt(t, s, owner, 2)
	nextMember := mesh.Member{Node: owner.Node, Cell: start.Authority.Cell, Incarnation: "replacement", Endpoint: start.Authority.Endpoint}
	kv.before = func() {
		if err := s.Attach(ctx, nextMember); err != nil {
			t.Fatal(err)
		}
	}
	key := commandKey("fenced", "input")
	command := entity.Command{Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 5}}
	if _, _, err := s.CommitVelocity(ctx, owner, start, key, command); !errors.Is(err, ErrFenced) {
		t.Fatalf("retired member escaped fencing: %v", err)
	}
	got := storedRecord(t, s, start.Authority.Entity)
	if got.Revision != start.Revision || got.State.Velocity != start.State.Velocity {
		t.Fatalf("retired member wrote state: %+v", got)
	}
	if found, err := s.LookupReceipt(ctx, start.Authority.Entity, key); err != nil || found {
		t.Fatalf("retired member wrote receipt: found=%t err=%v", found, err)
	}
}

func TestCommitVelocityFencesTopologyAndRefreshesColdMarker(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	start := createAt(t, s, owner, 2)
	id := start.Authority.Entity
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 5}}
	moved, _, err := s.CommitVelocity(ctx, owner, start, commandKey("move", "moving"), command)
	if err != nil {
		t.Fatal(err)
	}
	kv.before = func() {
		_, err := s.ApplyTopology(ctx, mesh.TopologyPlan{
			ID: "boundary", ExpectedVersion: 1, Assignments: topologyAssignments(6, owner.Node),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	kv.writes = 0
	command.Vector = foundation.Vec2{}
	stopped, replayed, err := s.CommitVelocity(ctx, owner, moved, commandKey("stop", "stopping"), command)
	if err != nil || replayed || stopped.State.Velocity != command.Vector || stopped.State.ViewVersion != moved.State.ViewVersion {
		t.Fatalf("stop = %+v replayed=%t err=%v", stopped, replayed, err)
	}
	if kv.writes != 2 {
		t.Fatalf("motion should retry after the topology compare, got %d attempts", kv.writes)
	}
	marker, found, err := kv.Memory.Get(ctx, s.workKey(owner.Node, id))
	if err != nil || !found || marker.Revision != stopped.Revision {
		t.Fatalf("cold marker did not update atomically: %+v found=%t err=%v", marker, found, err)
	}
}
func TestCommitGuardedVelocitySharesDirectReceipt(t *testing.T) {
	ctx := context.Background()
	store, owner, _ := setupTopology(t, authoritykv.NewMemory())
	start, err := store.Create(ctx, owner, entity.Spec{
		Kind: "fixture", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"value": {Public: true, Data: []byte("1")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	command := entity.Command{Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1}}
	key := commandKey("shared-input", "same-effect")
	applied, replayed, err := store.CommitLocalVelocity(ctx, owner, start.Authority.Cell, key, command)
	if err != nil || replayed {
		t.Fatalf("direct write: replayed=%t err=%v", replayed, err)
	}
	condition := entity.PublicUintCondition{Kind: start.State.Kind, Key: "value", NonZero: true}
	again, replayed, err := store.CommitGuardedLocalVelocity(ctx, owner, start.Authority.Cell, key, command, condition)
	if err != nil || !replayed || again.Revision != applied.Revision {
		t.Fatalf("guarded echo: replayed=%t revision=%d err=%v", replayed, again.Revision, err)
	}
	command.Vector.X++
	changed := commandKey(key.ID, "different-effect")
	if _, _, err := store.CommitGuardedLocalVelocity(ctx, owner, start.Authority.Cell, changed, command, condition); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("guarded request changed the existing effect: %v", err)
	}
	condition.Key = "missing"
	if _, _, err := store.CommitGuardedLocalVelocity(ctx, owner, start.Authority.Cell, changed, command, condition); !errors.Is(err, entity.ErrInvalidPublicUint) {
		t.Fatalf("operation conflict preceded the profile condition: %v", err)
	}
}
