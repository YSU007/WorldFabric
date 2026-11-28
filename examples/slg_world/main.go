// The example runs a camera and an event-driven march on a two-cell Space.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/slg"
)

func main() {
	planned := flag.Bool("plan-route", false, "plan a detour around a static wall")
	sticky := flag.Bool("sticky-authority", false, "keep authority in the original cell after movement")
	flag.Parse()
	if err := example(context.Background(), *planned, *sticky); err != nil {
		log.Fatal(err)
	}
}

func example(ctx context.Context, planned, sticky bool) error {
	const step = 500 * time.Millisecond
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	spaceConfig := world.SpaceConfig{
		ID: "overworld", Bounds: bounds, GhostMargin: 4, ChunkSize: 8, IndexSize: 2,
		Mode: simulation.EventDriven, TickInterval: step, EventLimit: 64,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 16}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -16}, Max: bounds.Max}},
		},
	}
	if sticky {
		spaceConfig.OwnershipPolicy = world.StickyOwnership{}
	}
	kernel, err := world.New(world.Config{ID: "slg", Spaces: []world.SpaceConfig{spaceConfig}})
	if err != nil {
		return err
	}
	space, _ := kernel.Space("overworld")
	start := time.Unix(0, 0).UTC()
	now := start
	runtime, err := profile.NewLocal(space, start)
	if err != nil {
		return err
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = bounds, 8
	config.Now = func() time.Time { return now }
	if planned {
		config.Navigation, err = movement.NewNavigator(bounds, []foundation.Bounds{{
			Min: foundation.Vec2{X: -1}, Max: foundation.Vec2{X: 1, Y: 2},
		}}, 0.5)
		if err != nil {
			return err
		}
	}
	game, err := slg.New(runtime, config)
	if err != nil {
		return err
	}

	const alliance = "north"
	if _, err := game.AddCity(ctx, alliance, "Harbor", foundation.Vec2{X: -6, Y: 1}); err != nil {
		return err
	}
	if _, err := game.AddCity(ctx, "south", "Outpost", foundation.Vec2{X: 6, Y: 1}); err != nil {
		return err
	}
	if _, err := game.AddResource(ctx, "Iron", foundation.Vec2{X: 5, Y: 1}, 300); err != nil {
		return err
	}
	troop, err := game.AddTroop(ctx, alliance, "Scouts", foundation.Vec2{X: -4, Y: 1}, 40)
	if err != nil {
		return err
	}
	if planned {
		err = game.MarchTo(ctx, alliance, slg.RouteRequest{
			ID: "survey", Troop: troop, Speed: 2, Destination: foundation.Vec2{X: 4, Y: 1},
		})
	} else {
		err = game.March(ctx, alliance, slg.MarchRequest{
			ID: "survey", Troop: troop, Speed: 2,
			Waypoints: []foundation.Vec2{{X: 0, Y: 1}, {X: 4, Y: 1}},
		})
	}
	if err != nil {
		return err
	}
	initial, err := game.Troop(ctx, alliance, troop)
	if err != nil {
		return err
	}
	var samples []time.Time
	if planned {
		for _, point := range initial.Waypoints {
			samples = append(samples, point.At)
		}
	} else {
		for i := range 9 {
			samples = append(samples, start.Add(time.Duration(i)*step))
		}
	}

	// Deterministically advance the kernel at the recorded deadlines.
	next := 1
	for _, sample := range samples {
		now = sample
		elapsed := now.Sub(start)
		if next < len(initial.Waypoints) && initial.Waypoints[next].At.Equal(now) {
			if err := runtime.Advance(ctx); err != nil {
				return err
			}
			if _, at := space.Time(); time.Duration(at) != elapsed {
				return fmt.Errorf("expected an event at %s, kernel reached %s", elapsed, time.Duration(at))
			}
			next++
		}
		state, err := game.Troop(ctx, alliance, troop)
		if err != nil {
			return err
		}
		owner, ok := space.Owner(troop)
		if !ok {
			return fmt.Errorf("missing owner for troop %d", troop)
		}
		if planned {
			fmt.Printf("elapsed=%s troop=%d status=%s waypoint=(%.1f,%.1f) cell=%s epoch=%d\n",
				elapsed, troop, state.Status, state.StoredPosition.X, state.StoredPosition.Y, owner.Cell, owner.Epoch)
		} else {
			fmt.Printf("elapsed=%s troop=%d status=%s position=%.1f committed=%.1f cell=%s epoch=%d\n",
				elapsed, troop, state.Status, state.Position.X, state.StoredPosition.X, owner.Cell, owner.Epoch)
		}
	}

	if sticky {
		positionCell, positionFound := space.SpatialCell(troop)
		authority, authorityFound := space.Owner(troop)
		if !positionFound || !authorityFound || positionCell != "east" || authority != (world.Authority{Cell: "west", Epoch: 1}) {
			return fmt.Errorf("expected independent placement for troop %d, got spatial Cell %q and authority %+v",
				troop, positionCell, authority)
		}
		fmt.Printf("troop=%d spatial-cell=%s authority-cell=%s epoch=%d\n", troop, positionCell, authority.Cell, authority.Epoch)
	}

	detail, err := game.Camera(ctx, alliance, slg.Camera{Bounds: bounds, Zoom: 0})
	if err != nil {
		return err
	}
	overview, err := game.Camera(ctx, alliance, slg.Camera{
		Bounds: bounds, Chunks: []foundation.GridCoord{{X: 0, Y: 0}}, Zoom: 1,
	})
	if err != nil {
		return err
	}
	aggregate, err := game.Camera(ctx, alliance, slg.Camera{Bounds: bounds, Zoom: 2})
	if err != nil {
		return err
	}
	fmt.Printf("camera detailed=%d eastern-overview=%d\n", len(detail.Entities), len(overview.Entities))
	for _, chunk := range aggregate.Chunks {
		fmt.Printf("chunk=(%d,%d) cities=%d resources=%d troops=%d\n",
			chunk.Coord.X, chunk.Coord.Y, chunk.Cities, chunk.Resources, chunk.Troops)
	}
	const defendingAlliance, initialUnits = "south", 30
	defenderPosition := foundation.Vec2{X: -0.5, Y: 2.5}
	if sticky {
		defenderPosition.X = 5
	}
	defender, err := game.AddTroop(ctx, defendingAlliance, "Border patrol", defenderPosition, initialUnits)
	if err != nil {
		return err
	}
	config.BattleRange = 5
	config.Visibility = func(viewer string, target entity.View) bool {
		return viewer == alliance && target.ID == defender
	}
	battle, err := slg.New(runtime, config)
	if err != nil {
		return err
	}
	request := slg.BattleRequest{ID: "border-battle", Troop: troop, Target: defender}
	for range 2 {
		if err := battle.Battle(ctx, alliance, request); err != nil {
			return err
		}
	}
	target, err := game.Troop(ctx, defendingAlliance, defender)
	if err != nil {
		return err
	}
	sourceOwner, sourceActive := space.Owner(troop)
	targetOwner, targetActive := space.Owner(defender)
	if !sourceActive || !targetActive || sourceOwner.Cell == targetOwner.Cell || target.Units != initialUnits-config.BattleDamage {
		return fmt.Errorf("expected one cross-cell battle settlement, got source %s, target %s, units %d",
			sourceOwner.Cell, targetOwner.Cell, target.Units)
	}
	fmt.Printf("battle source=%s target=%s defender-units=%d\n", sourceOwner.Cell, targetOwner.Cell, target.Units)
	return nil
}
