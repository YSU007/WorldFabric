package world

import (
	"context"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
)

func TestCellPopulationFollowsPhysicalPlacementAndAuthorityIndependently(t *testing.T) {
	ctx := context.Background()
	space := ownershipSpace(t, StickyOwnership{}, 2, 0)
	check := func(total uint64, cells ...CellPopulation) {
		t.Helper()
		actual, err := space.InspectPopulation(ctx)
		if err != nil || actual.LogicalEntities != total || !slices.Equal(actual.Cells, cells) {
			t.Fatalf("unexpected Runtime Cell population: %+v, %v. Want %+v", actual, err, cells)
		}
	}
	check(0, CellPopulation{Cell: "east"}, CellPopulation{Cell: "west"})
	id := spawnOwnershipSubject(t, space, -1)
	check(1, CellPopulation{Cell: "east"}, CellPopulation{Cell: "west", Spatial: 1, Authority: 1})
	bounds := space.Topology().Bounds
	if err := space.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	check(1, CellPopulation{Cell: "east", Spatial: 1}, CellPopulation{Cell: "west", Authority: 1})
	if _, ok := space.Ghost("east", id); !ok {
		t.Fatal("test requires the real same-entity Ghost in East")
	}
	if _, err := space.TransferAuthority(ctx, id, Authority{Cell: "west", Epoch: 1}, "east"); err != nil {
		t.Fatal(err)
	}
	check(1, CellPopulation{Cell: "east", Spatial: 1, Authority: 1}, CellPopulation{Cell: "west"})
	if _, err := space.ApplyTopology(ctx, TopologyPlan{
		ID: "join", ExpectedVersion: 1, Cells: []partition.Cell{{ID: "west", Bounds: bounds}},
	}); err != nil {
		t.Fatal(err)
	}
	check(1, CellPopulation{Cell: "west", Spatial: 1, Authority: 1})
	if err := space.Apply(ctx, entity.Command{Target: id, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	check(0, CellPopulation{Cell: "west"})
}

func TestPositionedTimersFollowCanonicalTargetAcrossMoveTopologyAndDespawn(t *testing.T) {
	ctx := context.Background()
	space := ownershipSpace(t, StickyOwnership{}, 2, 0)
	west := spawnOwnershipSubject(t, space, -3)
	east := spawnOwnershipSubject(t, space, 3)
	check := func(queue uint64, counts map[foundation.CellID]uint64) {
		t.Helper()
		sample, err := space.InspectPopulation(ctx)
		if err != nil || sample.PendingCommands != queue || len(sample.Cells) != len(counts) {
			t.Fatalf("sample=%+v, err=%v; want queue %d and counts %v", sample, err, queue, counts)
		}
		for _, cell := range sample.Cells {
			if wanted, present := counts[cell.Cell]; !present || wanted != cell.PendingTimers {
				t.Fatalf("unexpected Runtime Cell timers: %+v, want %v", sample.Cells, counts)
			}
		}
	}
	moves := func(id foundation.EntityID, x float64) entity.Command {
		return entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: x}}
	}
	first, err := space.Schedule(ctx, foundation.SimTime(time.Second), moves(west, 4))
	if err != nil {
		t.Fatal(err)
	}
	second, err := space.Schedule(ctx, foundation.SimTime(4*time.Second), moves(east, 6))
	if err != nil {
		t.Fatal(err)
	}
	check(2, map[foundation.CellID]uint64{"west": 1, "east": 1})
	if !space.CancelEvent(first) {
		t.Fatal("expected cancellation")
	}
	check(1, map[foundation.CellID]uint64{"west": 0, "east": 1})
	stamp := time.Unix(1000, 0)
	initial := entity.Command{Target: east, Kind: entity.SetComponent, Key: "stage", Component: entity.Component{Public: true, Data: []byte("ready")}}
	plan := simulation.Plan{ID: "first", Group: "march", Command: initial, Timers: []simulation.TimedCommand{
		{At: stamp.Add(time.Second), Command: moves(east, -3)},
		{At: stamp.Add(2 * time.Second), Command: moves(east, -4)},
	}}
	if err := space.ApplyPlan(ctx, stamp, plan); err != nil {
		t.Fatal(err)
	}
	check(3, map[foundation.CellID]uint64{"west": 0, "east": 3})
	plan.ID = "replace"
	plan.Timers = plan.Timers[:1]
	if err := space.ApplyPlan(ctx, stamp, plan); err != nil {
		t.Fatal(err)
	}
	check(2, map[foundation.CellID]uint64{"west": 0, "east": 2})
	if _, err := space.Step(ctx); err != nil {
		t.Fatal(err)
	}
	check(1, map[foundation.CellID]uint64{"west": 1, "east": 0})
	if _, err := space.ApplyTopology(ctx, TopologyPlan{
		ID: "join-timers", ExpectedVersion: 1, Cells: []partition.Cell{{ID: "east", Bounds: space.Topology().Bounds}},
	}); err != nil {
		t.Fatal(err)
	}
	check(1, map[foundation.CellID]uint64{"east": 1})
	if err := space.Apply(ctx, entity.Command{Target: east, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	check(1, map[foundation.CellID]uint64{"east": 0})
	if !space.CancelEvent(second) {
		t.Fatal("despawn discarded a queue entry owned by the scheduler")
	}
	check(0, map[foundation.CellID]uint64{"east": 0})
}
