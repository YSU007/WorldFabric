// multi_cell shows a single entity retaining its identity and its observers across Cell boundaries.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
)

type status struct {
	Tick   foundation.TickID   `json:"tick"`
	Entity foundation.EntityID `json:"entity"`
	Owner  world.Authority     `json:"owner"`
	West   interest.Frame      `json:"west"`
	East   interest.Frame      `json:"east"`
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, out io.Writer) error {
	const (
		west foundation.CellID = "west"
		east foundation.CellID = "east"
	)
	min := foundation.Vec2{X: -8, Y: -8}
	max := foundation.Vec2{X: 8, Y: 8}
	w, err := world.New(world.Config{ID: "example", Spaces: []world.SpaceConfig{{
		ID: "overworld", Bounds: foundation.Bounds{Min: min, Max: max},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8, GhostMargin: 4,
		Cells: []partition.Cell{
			{ID: west, Bounds: foundation.Bounds{Min: min, Max: foundation.Vec2{Y: max.Y}}},
			{ID: east, Bounds: foundation.Bounds{Min: foundation.Vec2{Y: min.Y}, Max: max}},
		},
	}}})
	if err != nil {
		return err
	}
	s, ok := w.Space("overworld")
	if !ok {
		return fmt.Errorf("configured space missing")
	}
	id, err := s.Spawn(ctx, entity.Spec{Kind: "traveler", Position: foundation.Vec2{X: -2}, Velocity: foundation.Vec2{X: 2}})
	if err != nil {
		return err
	}
	if _, err := s.Schedule(ctx, foundation.SimTime(2*time.Second), entity.Command{
		Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: -1},
	}); err != nil {
		return err
	}

	westObserver, err := s.NewCellObserver(west)
	if err != nil {
		return err
	}
	eastObserver, err := s.NewCellObserver(east)
	if err != nil {
		return err
	}
	region, err := interest.Circle(foundation.Vec2{}, 3)
	if err != nil {
		return err
	}
	allow := func(entity.View) bool { return true }
	encoder := json.NewEncoder(out)
	emit := func(tick foundation.TickID, westFrame, eastFrame interest.Frame) error {
		owner, ok := s.Owner(id)
		if !ok {
			return fmt.Errorf("traveler %d has no owner at tick %d", id, tick)
		}
		return encoder.Encode(status{Tick: tick, Entity: id, Owner: owner, West: westFrame, East: eastFrame})
	}

	westFrame, err := westObserver.Resync(region, allow)
	if err != nil {
		return err
	}
	eastFrame, err := eastObserver.Resync(region, allow)
	if err != nil {
		return err
	}
	if err := emit(0, westFrame, eastFrame); err != nil {
		return err
	}
	for range 3 {
		result, err := s.Step(ctx)
		if err != nil {
			return err
		}
		for _, event := range result.Events {
			if event.Err != nil {
				return event.Err
			}
		}
		for _, motion := range result.MotionErrors {
			return motion.Err
		}
		westFrame, err = westObserver.Pull(region, allow)
		if err != nil {
			return err
		}
		eastFrame, err = eastObserver.Pull(region, allow)
		if err != nil {
			return err
		}
		if err := emit(result.Tick, westFrame, eastFrame); err != nil {
			return err
		}
	}
	return nil
}
