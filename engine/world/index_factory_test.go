package world

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/spatial"
)

func TestLocalHexIndexAcrossGhostAndTopologyChanges(t *testing.T) {
	ctx := context.Background()
	config := hexFactorySpaceConfig()
	config.Cell = ""
	config.Cells = splitIndexTestSpace(config.Bounds, 0)
	var instances []*spatial.HexGrid
	config.IndexFactory = func(bounds foundation.Bounds) (spatial.Index, error) {
		if bounds != config.Bounds {
			t.Fatalf("index bounds = %v, want the complete Space %v", bounds, config.Bounds)
		}
		index, err := spatial.NewHexGrid(1)
		instances = append(instances, index)
		return index, err
	}
	w, err := New(Config{ID: "world", Spaces: []SpaceConfig{config}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space(config.ID)
	if len(instances) != 4 {
		t.Fatalf("two Real and two Ghost indexes required, got %d", len(instances))
	}
	start := foundation.Vec2{X: 1, Y: -1}
	id, err := s.Spawn(ctx, entity.Spec{Kind: "troop", Position: start})
	if err != nil {
		t.Fatal(err)
	}
	assertIndexTestGhost(t, s, "west", "east", id, 1, start)
	if got, err := s.Query(indexTestPoint(t, start)); err != nil || len(got) != 1 || got[0].ID != id {
		t.Fatalf("world query must return the Real exactly once: %+v, %v", got, err)
	}

	destination := foundation.Vec2{X: -1.5, Y: -1}
	if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: destination}); err != nil {
		t.Fatal(err)
	}
	assertIndexTestGhost(t, s, "east", "west", id, 2, destination)
	if _, ok := s.Ghost("west", id); ok {
		t.Fatal("the new Real owner still has its previous Ghost")
	}
	oldReal := s.cells["west"].real
	plan := TopologyPlan{ID: "offset", ExpectedVersion: 1, Cells: splitIndexTestSpace(config.Bounds, -2)}
	topology, err := s.ApplyTopology(ctx, plan)
	if err != nil || topology.Version != 2 {
		t.Fatalf("replace topology = %+v, %v", topology, err)
	}
	if got, ok := s.Owner(id); !ok || got != (Authority{Cell: "east", Epoch: 3}) {
		t.Fatalf("rebuild lost the Real: %+v, %v", got, ok)
	}
	assertIndexTestGhost(t, s, "west", "east", id, 3, destination)
	if got := oldReal.Query(nil, config.Bounds); !slices.Equal(got, []foundation.EntityID{id}) || s.cells["east"].real == oldReal {
		t.Fatalf("topology staging reused or mutated the previous live index: %v", got)
	}
	if _, err := s.ApplyTopology(ctx, plan); err != nil || len(instances) != 8 {
		t.Fatalf("rebuild allocated %d indexes including the idempotent retry: %v", len(instances), err)
	}
	seen := make(map[*spatial.HexGrid]bool, len(instances))
	for _, index := range instances {
		if seen[index] {
			t.Fatal("factory did not allocate independent indexes")
		}
		seen[index] = true
	}
}

func TestIndexFactoryFailureLeavesActiveTopologyIntact(t *testing.T) {
	ctx := context.Background()
	config := hexFactorySpaceConfig()
	failed := errors.New("index setup failed")
	calls, stopAt := 0, 3
	config.IndexFactory = func(foundation.Bounds) (spatial.Index, error) {
		calls++
		if calls == stopAt {
			return nil, failed
		}
		return spatial.NewHexGrid(1)
	}
	w, err := New(Config{ID: "world", Spaces: []SpaceConfig{config}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space(config.ID)
	position := foundation.Vec2{X: 1, Y: -1}
	id, err := s.Spawn(ctx, entity.Spec{Kind: "troop", Position: position})
	if err != nil {
		t.Fatal(err)
	}
	oldReal := s.cells["west"].real
	plan := TopologyPlan{ID: "split", ExpectedVersion: 1, Cells: splitIndexTestSpace(config.Bounds, 0)}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, failed) {
		t.Fatalf("failed index construction = %v", err)
	}
	owner, live := s.Owner(id)
	if !live || owner != (Authority{Cell: "west", Epoch: 1}) || s.Topology().Version != 1 || s.cells["west"].real != oldReal ||
		w.cellOwners["east"] != "" || !slices.Equal(oldReal.Query(nil, config.Bounds), []foundation.EntityID{id}) {
		t.Fatal("a failed build changed the live authority, registry or query index")
	}
	stopAt = 0
	if result, err := s.ApplyTopology(ctx, plan); err != nil || result.Version != 2 {
		t.Fatalf("same ChangeID cannot retry after a failed build: %+v, %v", result, err)
	}

	config.IndexFactory = func(foundation.Bounds) (spatial.Index, error) { return nil, nil }
	if _, err := New(Config{ID: "world", Spaces: []SpaceConfig{config}}); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil custom index = %v", err)
	}
	config.IndexFactory = nil
	if _, err := New(Config{ID: "world", Spaces: []SpaceConfig{config}}); !errors.Is(err, foundation.ErrCoordinate) {
		t.Fatalf("default Grid accepted the unset IndexSize: %v", err)
	}
}

func hexFactorySpaceConfig() SpaceConfig {
	return SpaceConfig{
		ID: "map", Cell: "west", ChunkSize: 2, GhostMargin: 2, TickInterval: time.Second, EventLimit: 8,
		Bounds: foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}},
	}
}

func splitIndexTestSpace(bounds foundation.Bounds, x float64) []partition.Cell {
	west, east := bounds, bounds
	west.Max.X, east.Min.X = x, x
	return []partition.Cell{{ID: "west", Bounds: west}, {ID: "east", Bounds: east}}
}

func indexTestPoint(t *testing.T, p foundation.Vec2) interest.Region {
	t.Helper()
	region, err := interest.Rectangle(foundation.Bounds{Min: p, Max: p})
	if err != nil {
		t.Fatal(err)
	}
	return region
}

func assertIndexTestGhost(t *testing.T, s *Space, at, owner foundation.CellID, id foundation.EntityID,
	epoch foundation.Epoch, position foundation.Vec2,
) {
	t.Helper()
	if s.cells[at].bounds.Owns(position) {
		t.Fatal("the test Ghost must lie outside its receiver's cell")
	}
	views, err := s.QueryCell(at, indexTestPoint(t, position))
	replica, found := s.Ghost(at, id)
	if err != nil || len(views) != 1 || views[0].ID != id || !found || replica.Owner != owner ||
		replica.Epoch != epoch || replica.View.Position != position {
		t.Fatalf("foreign position is missing from the Cell query: views=%+v replica=%+v err=%v", views, replica, err)
	}
}
