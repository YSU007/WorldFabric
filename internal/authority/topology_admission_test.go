package authority

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func writeAdmission(t *testing.T, s *Store, admission *topologyAdmission) {
	t.Helper()
	ctx := context.Background()
	live, err := s.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(topologyRecord{Topology: live.Topology, Admission: admission})
	if err != nil {
		t.Fatal(err)
	}
	ok, err := s.kv.Transact(ctx, []authoritykv.Check{s.topologyCheck(live)}, []authoritykv.Write{{
		Key: s.topologyKey(), Data: raw,
	}})
	if err != nil || !ok {
		t.Fatalf("write admission fixture: %v %v", ok, err)
	}
}

func TestTopologyAdmissionDrainsExistingMigrationThenFreezesOnlyItsCells(t *testing.T) {
	ctx := context.Background()
	s, west, east := setupTopology(t, authoritykv.NewMemory())
	ready, move := testHandoff(t, s, west, east, TargetReady)
	newEast := createAt(t, s, east, 15)
	newWest := createAt(t, s, west, 5)
	before, err := s.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeAdmission(t, s, &topologyAdmission{ChangeID: "split"})
	draining, err := s.TopologyState(ctx)
	if err != nil || draining.Revision <= before.Revision || draining.Topology.Version != before.Topology.Version ||
		len(draining.FrozenCells) != 0 {
		t.Fatalf("visible layout changed while draining: %+v %v", draining, err)
	}
	next := Migration{ID: "blocked", Target: east, TargetCell: "east", GeometryVersion: 1, Destination: moving(newWest.State, 16)}
	if _, err := s.Begin(ctx, west, newWest, next); !errors.Is(err, ErrFrozen) {
		t.Fatalf("new migration could start in Drain: %v", err)
	}
	if _, err := s.BeginBatch(ctx, west, []HandoffBatchStart{{Expected: newWest, Request: next}}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("new batch migration could start in Drain: %v", err)
	}
	if _, err := s.Begin(ctx, west, ready, move); err != nil {
		t.Fatalf("existing migration ID should still replay: %v", err)
	}
	id := ready.Authority.Entity
	advance(t, s, west, id, move.ID, Committing)
	advance(t, s, east, id, move.ID, Committed)
	if _, err := s.Commit(ctx, west, newWest, Update{State: newWest.State}); err != nil {
		t.Fatalf("local west commit failed in Drain: %v", err)
	}
	writeAdmission(t, s, &topologyAdmission{ChangeID: "split", FrozenCells: []foundation.CellID{"west"}})
	frozen, err := s.TopologyState(ctx)
	if err != nil || frozen.Revision <= draining.Revision || frozen.Topology.Version != before.Topology.Version ||
		len(frozen.FrozenCells) != 1 || frozen.FrozenCells[0] != "west" {
		t.Fatalf("invalid active layout in Freeze: %+v %v", frozen, err)
	}
	if _, err := s.GetActive(ctx, newWest.Authority.Entity); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen west remained available through the active route: %v", err)
	}
	if _, err := s.PrepareMotion(ctx, west); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen west could prepare motion: %v", err)
	}
	if _, err := s.PrepareMotion(ctx, east); err != nil {
		t.Fatalf("east could not prepare motion: %v", err)
	}
	if _, err := s.Create(ctx, west, entity.Spec{Kind: "blocked", Position: foundation.Vec2{X: 8}}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen west created an entity: %v", err)
	}
	if _, err := s.Commit(ctx, east, newEast, Update{State: newEast.State}); err != nil {
		t.Fatalf("unaffected east could not commit in Freeze: %v", err)
	}
	plan := mesh.TopologyPlan{ID: "would-overwrite", ExpectedVersion: 1, Assignments: topologyAssignments(9, west.Node)}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrFrozen) {
		t.Fatalf("second topology could bypass the internal gate: %v", err)
	}
}
