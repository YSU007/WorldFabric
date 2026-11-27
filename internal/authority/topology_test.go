package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var topologyBounds = foundation.Bounds{
	Min: foundation.Vec2{Y: -5},
	Max: foundation.Vec2{X: 20, Y: 5},
}

func topologyAssignments(boundary float64, west foundation.NodeID) []mesh.Assignment {
	return []mesh.Assignment{
		{Cell: "west", Node: west, Bounds: foundation.Bounds{
			Min: topologyBounds.Min, Max: foundation.Vec2{X: boundary, Y: topologyBounds.Max.Y},
		}},
		{Cell: "east", Node: "two", Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: boundary, Y: topologyBounds.Min.Y}, Max: topologyBounds.Max,
		}},
	}
}

func setupTopology(t testing.TB, kv authoritykv.Store) (*Store, mesh.Identity, mesh.Identity) {
	t.Helper()
	s, source, target := setup(t, kv)
	initial, err := s.EnsureTopology(context.Background(), topologyBounds, topologyAssignments(10, source.Node))
	if err != nil || initial.Version != 1 || initial.Bounds != topologyBounds {
		t.Fatalf("ensure topology = %+v, %v", initial, err)
	}
	return s, source, target
}

func createAt(t *testing.T, s *Store, owner mesh.Identity, x float64) Record {
	t.Helper()
	r, err := s.Create(context.Background(), owner, entity.Spec{Kind: "subject", Position: foundation.Vec2{X: x}})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func storedRecord(t *testing.T, s *Store, id foundation.EntityID) Record {
	t.Helper()
	r, err := s.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func assertTopologyVersion(t *testing.T, s *Store, want uint64) {
	t.Helper()
	got, err := s.Topology(context.Background())
	if err != nil || got.Version != want {
		t.Fatalf("committed topology = %+v, %v, expected version %d", got, err, want)
	}
}

func TestTopologySwitchKeepsIdentityTimersAndReceipts(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	shift := addTimer(t, s, source, createAt(t, s, source, 8))
	stays := createAt(t, s, source, 2)
	operation := commandKey("existing-receipt", "confirmed operation")
	shift, err := s.Commit(ctx, source, shift, Update{State: shift.State, Timers: shift.Timers, Key: &operation})
	if err != nil {
		t.Fatal(err)
	}
	plan := mesh.TopologyPlan{ID: "boundary-change", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node)}
	// A lost transaction ACK is resolved by the receipt from the same CAS.
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("expected applied but unacknowledged transaction, got %t, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	committed, err := s.ApplyTopology(ctx, plan)
	if err != nil || committed.Version != 2 || committed.ChangeID != plan.ID || committed.ChangedAt.IsZero() {
		t.Fatalf("apply with lost ACK = %+v, %v", committed, err)
	}
	moved := storedRecord(t, s, shift.Authority.Entity)
	if moved.Authority.Entity != shift.Authority.Entity || moved.Authority.Node != target.Node ||
		moved.Authority.Cell != "east" || moved.Authority.Epoch != shift.Authority.Epoch+1 ||
		moved.Fencing == shift.Fencing || moved.State.Version != shift.State.Version ||
		moved.State.Position != shift.State.Position || !slices.EqualFunc(moved.Timers, shift.Timers, equalTimer) {
		t.Fatalf("migration did not preserve identity/state/timers or advance fence: before=%+v after=%+v", shift, moved)
	}
	if still := storedRecord(t, s, stays.Authority.Entity); still.Authority != stays.Authority || still.Fencing != stays.Fencing ||
		still.Revision != stays.Revision {
		t.Fatalf("unchanged owner received an unnecessary fence update: %+v", still)
	}
	if found, err := s.LookupReceipt(ctx, moved.Authority.Entity, operation); err != nil || !found {
		t.Fatalf("command receipt after topology change = %t, %v", found, err)
	}
	if _, err := s.Commit(ctx, source, shift, Update{State: shift.State, Timers: shift.Timers}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old writer committed after topology switch: %v", err)
	}

	spare := testMember("standby", "west", "boot-c")
	if err := s.Attach(ctx, spare); err != nil {
		t.Fatal(err)
	}
	second := mesh.TopologyPlan{ID: "reassign-west", ExpectedVersion: 2, Assignments: topologyAssignments(6, spare.Node)}
	if next, err := s.ApplyTopology(ctx, second); err != nil || next.Version != 3 {
		t.Fatalf("reassign to attached standby = %+v, %v", next, err)
	}
	assigned := storedRecord(t, s, stays.Authority.Entity)
	if assigned.Authority.Node != spare.Node || assigned.Authority.Cell != stays.Authority.Cell ||
		assigned.Authority.Epoch != stays.Authority.Epoch+1 || assigned.Fencing == stays.Fencing {
		t.Fatalf("reassignment did not fence prior node: %+v", assigned)
	}

	slices.Reverse(plan.Assignments)
	historical, err := s.ApplyTopology(ctx, plan)
	if err != nil || historical.Version != committed.Version || historical.ChangeID != committed.ChangeID ||
		historical.ChangedAt != committed.ChangedAt || !slices.Equal(historical.Assignments, committed.Assignments) {
		t.Fatalf("idempotent historical receipt = %+v, %v", historical, err)
	}
	plan.Assignments = topologyAssignments(5, source.Node)
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatalf("same change ID with a different proposed layout = %v", err)
	}
	current, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, source.Node))
	if err != nil || current.Version != 3 {
		t.Fatalf("restart with stale initial layout = %+v, %v", current, err)
	}
	assertTopologyVersion(t, s, 3)
}

func equalTimer(a, b Timer) bool {
	return a.ID == b.ID && a.At.Equal(b.At) && a.Command.Target == b.Command.Target &&
		a.Command.Kind == b.Command.Kind && a.Command.Vector == b.Command.Vector && a.Command.Key == b.Command.Key &&
		equalComponent(a.Command.Component, b.Command.Component)
}

func TestTopologyCompareRejectsEntityChangesDuringPlanning(t *testing.T) {
	ctx := context.Background()
	t.Run("position changes within an affected cell", func(t *testing.T) {
		kv := &testKV{Store: authoritykv.NewMemory()}
		s, source, target := setupTopology(t, kv)
		r := createAt(t, s, source, 2)
		plan := mesh.TopologyPlan{ID: "moving", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node)}
		kv.arm(func() {
			_, err := s.Commit(ctx, source, r, Update{State: moving(r.State, 8)})
			if err != nil {
				t.Fatalf("concurrent move: %v", err)
			}
		}, nil)
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
			t.Fatalf("topology missed concurrent move from an initially unchanged owner: %v", err)
		}
		assertTopologyVersion(t, s, 1)
		if _, err := s.ApplyTopology(ctx, plan); err != nil {
			t.Fatal(err)
		}
		if moved := storedRecord(t, s, r.Authority.Entity); moved.Authority.Node != target.Node || moved.State.Position.X != 8 {
			t.Fatalf("replanned move did not observe the committed position: %+v", moved)
		}
	})
	t.Run("entity created after the snapshot", func(t *testing.T) {
		kv := &testKV{Store: authoritykv.NewMemory()}
		s, source, target := setupTopology(t, kv)
		var inserted Record
		kv.arm(func() { inserted = createAt(t, s, source, 8) }, nil)
		plan := mesh.TopologyPlan{ID: "created", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node)}
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
			t.Fatalf("topology missed concurrently issued ID: %v", err)
		}
		assertTopologyVersion(t, s, 1)
		if _, err := s.ApplyTopology(ctx, plan); err != nil {
			t.Fatal(err)
		}
		if moved := storedRecord(t, s, inserted.Authority.Entity); moved.Authority.Node != target.Node {
			t.Fatalf("replanned topology missed created entity: %+v", moved)
		}
	})
	t.Run("migration begins from an unchanged source cell", func(t *testing.T) {
		kv := &testKV{Store: authoritykv.NewMemory()}
		s, west, east := setupTopology(t, kv)
		spare := testMember("standby", "west", "boot-c")
		if err := s.Attach(ctx, spare); err != nil {
			t.Fatal(err)
		}
		r := createAt(t, s, east, 12)
		kv.arm(func() {
			_, err := s.Begin(ctx, east, r, Migration{
				ID: "began-after-scan", Target: west, TargetCell: "west", GeometryVersion: 1,
				Destination: moving(r.State, 8),
			})
			if err != nil {
				t.Fatalf("concurrent Begin: %v", err)
			}
		}, nil)
		plan := mesh.TopologyPlan{ID: "reassign-during-handoff", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
			t.Fatalf("topology missed new migration in unchanged cell: %v", err)
		}
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrFrozen) {
			t.Fatalf("topology allowed an unfinished migration: %v", err)
		}
		assertTopologyVersion(t, s, 1)
	})
}

func TestTopologyGuardsStaleGeometryWrites(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	r := createAt(t, s, west, 2)
	plan := mesh.TopologyPlan{ID: "wins-race", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
	// This update is legal before the topology CAS only. The existing
	// authority and row revision remain unchanged when the bounds shrink.
	kv.arm(func() {
		if _, err := s.ApplyTopology(ctx, plan); err != nil {
			t.Fatalf("concurrent topology switch: %v", err)
		}
	}, nil)
	if _, err := s.Commit(ctx, west, r, Update{State: moving(r.State, 8)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("write using pre-change geometry succeeded: %v", err)
	}
	if _, err := s.Create(ctx, west, entity.Spec{Kind: "stale", Position: foundation.Vec2{X: 8}}); !errors.Is(err, ErrFenced) {
		t.Fatalf("create using old bounds succeeded: %v", err)
	}
	current := storedRecord(t, s, r.Authority.Entity)
	intent := Migration{ID: "geometry", Target: east, TargetCell: "east", Destination: moving(current.State, 8), GeometryVersion: 1}
	if _, err := s.Begin(ctx, west, current, intent); !errors.Is(err, ErrConflict) {
		t.Fatalf("Begin used a stale geometry version: %v", err)
	}
	intent.GeometryVersion = 2
	if _, err := s.Begin(ctx, west, current, intent); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		actor mesh.Identity
		stage Stage
	}{
		{west, Frozen}, {west, Transferring}, {east, TargetReady}, {east, Committed},
	} {
		if _, err := s.Advance(ctx, step.actor, r.Authority.Entity, intent.ID, step.stage); err != nil {
			t.Fatal(err)
		}
	}
	// The final state is already committed. Advancing its old migration
	// after a later geometry version must be rejected.
	plan = mesh.TopologyPlan{ID: "later", ExpectedVersion: 2, Assignments: topologyAssignments(5, west.Node)}
	if _, err := s.ApplyTopology(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Advance(ctx, east, r.Authority.Entity, intent.ID, Forwarding); !errors.Is(err, ErrConflict) {
		t.Fatalf("advanced migration using old geometry: %v", err)
	}
	if _, err := s.Recover(ctx, west, r.Authority.Entity); !errors.Is(err, ErrFenced) {
		t.Fatalf("old node recovered authoritative state: %v", err)
	}
}

func TestTopologyBootstrapFencesPreLayoutCreate(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, west, _ := setup(t, kv)
	kv.arm(func() {
		if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node)); err != nil {
			t.Fatalf("concurrent bootstrap: %v", err)
		}
	}, nil)
	if _, err := s.Create(ctx, west, entity.Spec{Kind: "wrong-cell", Position: foundation.Vec2{X: 12}}); !errors.Is(err, ErrFenced) {
		t.Fatalf("write admitted before initialization escaped the topology guard: %v", err)
	}
	if records, err := s.List(ctx); err != nil || len(records) != 0 {
		t.Fatalf("rejected create left records: %v, %v", records, err)
	}
	assertTopologyVersion(t, s, 1)
}

func TestTopologyCompareRejectsMemberReplacement(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, west, _ := setupTopology(t, kv)
	r := createAt(t, s, west, 8)
	newEast := testMember("two", "east", "boot-replacement")
	kv.arm(func() {
		if err := s.Attach(ctx, newEast); err != nil {
			t.Fatal(err)
		}
	}, nil)
	plan := mesh.TopologyPlan{ID: "member-replacement", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatalf("admitted a plan with a replaced member: %v", err)
	}
	assertTopologyVersion(t, s, 1)
	if _, err := s.ApplyTopology(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if got := storedRecord(t, s, r.Authority.Entity); identity(got.Authority) != memberIdentity(newEast) {
		t.Fatalf("replanned transfer used an old incarnation: %+v", got)
	}
}

func TestTopologyRejectsInvalidBasesAndAtomicLimits(t *testing.T) {
	ctx := context.Background()
	t.Run("bootstrap existing records", func(t *testing.T) {
		s, source, _ := setup(t, authoritykv.NewMemory())
		createAt(t, s, source, 12) // Old stores did not enforce a topology.
		if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, source.Node)); !errors.Is(err, ErrConflict) {
			t.Fatalf("bootstrap accepted an out-of-cell legacy record: %v", err)
		}
		if _, err := s.Topology(ctx); !errors.Is(err, ErrNotFound) {
			t.Fatalf("invalid topology was persisted: %v", err)
		}
	})
	t.Run("unattached or invalid targets", func(t *testing.T) {
		s, west, _ := setupTopology(t, authoritykv.NewMemory())
		plan := mesh.TopologyPlan{ID: "unavailable", ExpectedVersion: 1, Assignments: topologyAssignments(10, "unknown")}
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrNoMember) {
			t.Fatalf("unattached target = %v", err)
		}
		plan.Assignments = topologyAssignments(10, west.Node)
		plan.Assignments[1].Bounds.Min.X = 11
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
			t.Fatalf("layout with gap = %v", err)
		}
		assertTopologyVersion(t, s, 1)
	})
	t.Run("operation count falls back to batches", func(t *testing.T) {
		s, west, east := setupTopology(t, authoritykv.NewMemory())
		first := createAt(t, s, west, 8)
		for range maxTopologyOperations / 2 {
			createAt(t, s, west, 8)
		}
		plan := mesh.TopologyPlan{ID: "requires-batches", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
		if _, err := s.applyTopology(ctx, plan); !errors.Is(err, ErrTopologyLimit) {
			t.Fatalf("single transaction exceeded its expense limit: %v", err)
		}
		assertTopologyVersion(t, s, 1)
		if r := storedRecord(t, s, first.Authority.Entity); r.Authority != first.Authority {
			t.Fatalf("failed atomic transaction moved the entity: %+v", r)
		}
		top, err := s.ApplyTopology(ctx, plan)
		if err != nil || top.Version != 2 || top.ChangeID != plan.ID {
			t.Fatalf("bounded fallback failed: %+v %v", top, err)
		}
		if r := storedRecord(t, s, first.Authority.Entity); r.Authority.Node != east.Node ||
			r.Authority.Epoch != first.Authority.Epoch+1 || r.State.Position != first.State.Position || r.Fencing == first.Fencing {
			t.Fatalf("bounded fallback did not transfer state: %+v", r)
		}
	})
	t.Run("encoded state size preflight rejects before writes", func(t *testing.T) {
		kv := &standbyLargeRecordKV{failoverGeometryKV: &failoverGeometryKV{
			handoffKV: &handoffKV{Memory: authoritykv.NewMemory()},
		}}
		s, west, _ := setupTopology(t, kv)
		prefix := createAt(t, s, west, 7)
		r, err := s.Create(ctx, west, largeStandbySpec())
		if err != nil {
			t.Fatal(err)
		}
		kv.recordKey, kv.reject = s.recordKey(r.Authority.Entity), true
		plan := mesh.TopologyPlan{ID: "backend-size-limit", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrTopologyLimit) || !errors.Is(err, authoritykv.ErrRejected) {
			t.Fatalf("oversized record transfer = %v", err)
		}
		assertTopologyVersion(t, s, 1)
		for _, original := range []Record{prefix, r} {
			live := storedRecord(t, s, original.Authority.Entity)
			if live.Authority != original.Authority || live.Revision != original.Revision {
				t.Fatalf("preflight changed authority before rejecting a record: %+v", live.Authority)
			}
		}
		if _, err := s.TopologyProgress(ctx); !errors.Is(err, ErrNotFound) {
			t.Fatalf("preflight rejection left an active reservation: %v", err)
		}
		if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrTopologyCanceled) {
			t.Fatalf("the original ID was re-used after self-cancel: %v", err)
		}
		if _, err := s.Create(ctx, west, entity.Spec{Kind: "unfrozen", Position: foundation.Vec2{X: 2}}); err != nil {
			t.Fatalf("preflight rejection did not restore writes: %v", err)
		}
	})
}
