// worldd runs the deterministic single-node engine example.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

type status struct {
	Tick   foundation.TickID    `json:"tick"`
	Time   string               `json:"simulation_time"`
	Events []simulation.EventID `json:"events,omitempty"`
	Frame  interest.Frame       `json:"aoi"`
}

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

const defaultExampleWorld foundation.WorldID = "example"

func exampleWorld(ctx context.Context, id foundation.WorldID, captureLifecycle, largeMap bool, mapSize int, observerLimit uint16, tileTiming bool) (*world.World, *world.Space, error) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -32, Y: -32}, Max: foundation.Vec2{X: 32, Y: 32}}
	var origin foundation.Vec2
	if mapSize != 0 {
		half := float64(mapSize) / 2
		bounds = foundation.Bounds{Min: foundation.Vec2{X: -half, Y: -half}, Max: foundation.Vec2{X: half, Y: half}}
	}
	if largeMap {
		bounds = foundation.Bounds{
			Min: foundation.Vec2{X: 1e12, Y: -2e12},
			Max: foundation.Vec2{X: 1e12 + 1e6, Y: -2e12 + 250_000},
		}
		origin = foundation.Vec2{X: bounds.Min.X + 500_000, Y: bounds.Min.Y + 125_000}
	}
	w, err := world.New(world.Config{ID: id, CaptureLifecycle: captureLifecycle, Spaces: []world.SpaceConfig{{
		ID: "overworld", Cell: "origin",
		Bounds:    bounds,
		ChunkSize: 8, IndexSize: 4, SpatialTileDepth: 6, TickInterval: time.Second, EventLimit: 32, DebugObserverLimit: observerLimit,
		SpatialTileTiming: tileTiming,
	}}})
	if err != nil {
		return nil, nil, err
	}
	space, _ := w.Space("overworld")
	rover, err := space.Spawn(ctx, entity.Spec{
		Kind: "rover", Position: foundation.Vec2{X: origin.X - 3, Y: origin.Y}, Velocity: foundation.Vec2{X: 2},
	})
	if err != nil {
		return nil, nil, err
	}
	if _, err = space.Spawn(ctx, entity.Spec{Kind: "landmark", Position: foundation.Vec2{X: origin.X, Y: origin.Y + 1}}); err != nil {
		return nil, nil, err
	}
	if _, err = space.Schedule(ctx, foundation.SimTime(3500*time.Millisecond), entity.Command{
		Target: rover, Kind: entity.Move, Vector: origin,
	}); err != nil {
		return nil, nil, err
	}
	return w, space, nil
}

func demo(ctx context.Context, out io.Writer) error {
	_, space, err := exampleWorld(ctx, defaultExampleWorld, false, false, 0, 0, false)
	if err != nil {
		return err
	}
	region, err := interest.Circle(foundation.Vec2{}, 2)
	if err != nil {
		return err
	}
	observer := space.NewObserver()
	defer observer.Close()
	visible := func(entity.View) bool { return true }
	frame, err := observer.Resync(region, visible)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	if err = enc.Encode(status{Time: "0s", Frame: frame}); err != nil {
		return err
	}
	for range 5 {
		result, err := space.Step(ctx)
		if err != nil {
			return err
		}
		frame, err := observer.Pull(region, visible)
		if err != nil {
			return err
		}
		s := status{Tick: result.Tick, Time: time.Duration(result.Time).String(), Frame: frame}
		for _, event := range result.Events {
			if event.Err != nil {
				return event.Err
			}
			s.Events = append(s.Events, event.ID)
		}
		for _, failure := range result.MotionErrors {
			return failure.Err
		}
		if err := enc.Encode(s); err != nil {
			return err
		}
	}
	return nil
}
