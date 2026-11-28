// The example runs the same MMO gameplay adapter on a local two-cell Space.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/mmo"
)

func main() {
	if err := example(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func example(ctx context.Context) error {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -24, Y: -24}, Max: foundation.Vec2{X: 24, Y: 24}}
	config := mmo.DefaultConfig()
	config.Bounds, config.TickInterval = bounds, 100*time.Millisecond
	kernel, err := world.New(world.Config{ID: "mmo", Spaces: []world.SpaceConfig{{
		ID: "world", Bounds: bounds, GhostMargin: 8, ChunkSize: 8, IndexSize: 2,
		TickInterval: config.TickInterval, EventLimit: 32,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 24}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -24}, Max: bounds.Max}},
		},
	}}})
	if err != nil {
		return err
	}
	space, _ := kernel.Space("world")
	runtime, err := profile.NewLocal(space, time.Unix(0, 0))
	if err != nil {
		return err
	}
	game, err := mmo.New(runtime, config)
	if err != nil {
		return err
	}
	npc, err := game.AddNPC(ctx, "guard", foundation.Vec2{X: 2})
	if err != nil {
		return err
	}
	player, err := game.Join(ctx, profile.JoinRequest{Name: "pilot", Position: foundation.Vec2{X: -1}})
	if err != nil {
		return err
	}
	if err := game.Strike(ctx, player, profile.StrikeRequest{ID: "border-strike", Target: npc}); err != nil {
		return err
	}
	guard, err := runtime.View(ctx, npc)
	if err != nil {
		return err
	}
	playerOwner, playerActive := space.Owner(player)
	npcOwner, npcActive := space.Owner(npc)
	wantHealth := fmt.Sprint(config.MaxHealth - min(config.MaxHealth, config.AttackDamage))
	if !playerActive || !npcActive || playerOwner.Cell == npcOwner.Cell || string(guard.Components[mmo.HealthKey]) != wantHealth {
		return fmt.Errorf("expected a cross-cell strike, got source %s, target %s, health %s",
			playerOwner.Cell, npcOwner.Cell, guard.Components[mmo.HealthKey])
	}
	fmt.Printf("strike source=%s target=%s guard-health=%s\n", playerOwner.Cell, npcOwner.Cell, guard.Components[mmo.HealthKey])
	if err := game.Input(ctx, player, profile.InputRequest{ID: "walk", Velocity: foundation.Vec2{X: 4}}); err != nil {
		return err
	}
	seen := make(map[foundation.EntityID]struct{})
	for i := range 6 {
		authority, _ := space.Owner(player)
		state, _ := space.Snapshot(player)
		views, err := game.Observe(ctx, player, seen)
		if err != nil {
			return err
		}
		clear(seen)
		for _, view := range views {
			seen[view.ID] = struct{}{}
		}
		fmt.Printf("tick=%d player=%d x=%.2f cell=%s epoch=%d visible=%d\n",
			i, player, state.Position.X, authority.Cell, authority.Epoch, len(views))
		if err := game.Step(ctx); err != nil {
			return err
		}
	}
	return nil
}
