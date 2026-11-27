// The example runs a camera and an event-driven march on a two-cell Space.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/slg"
)

func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func example(ctx context.Context) error {
	const step = 500 * time.Millisecond
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	kernel, err := world.New(world.Config{ID: "slg", Spaces: []world.SpaceConfig{{
		ID: "overworld", Bounds: bounds, GhostMargin: 4, ChunkSize: 8, IndexSize: 2,
		Mode: simulation.EventDriven, TickInterval: step, EventLimit: 64,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 16}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -16}, Max: bounds.Max}},
		},
	}}})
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
	if err := game.March(ctx, alliance, slg.MarchRequest{
		ID: "survey", Troop: troop, Speed: 2,
		Waypoints: []foundation.Vec2{{X: 0, Y: 1}, {X: 4, Y: 1}},
	}); err != nil {
		return err
	}

	// The clock advances without sleeping. Only the waypoint and arrival timers
	// commit positions to the kernel. Intermediate positions come from the path.
	for i := range 9 {
		elapsed := time.Duration(i) * step
		now = start.Add(elapsed)
		if elapsed == 2*time.Second || elapsed == 4*time.Second {
			if err := runtime.Advance(ctx); err != nil {
				return err
			}
			if _, at := space.Time(); time.Duration(at) != elapsed {
				return fmt.Errorf("expected an event at %s, kernel reached %s", elapsed, time.Duration(at))
			}
		}
		state, err := game.Troop(ctx, alliance, troop)
		if err != nil {
			return err
		}
		owner, ok := space.Owner(troop)
		if !ok {
			return fmt.Errorf("missing owner for troop %d", troop)
		}
		fmt.Printf("elapsed=%s troop=%d status=%s position=%.1f committed=%.1f cell=%s epoch=%d\n",
			elapsed, troop, state.Status, state.Position.X, state.StoredPosition.X, owner.Cell, owner.Epoch)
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
	return nil
}
