package main

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/profiles/slg"
)

func TestGameProfilesShareWorldKernel(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	realtimeConfig := mmo.DefaultConfig()
	realtimeConfig.Bounds = bounds
	kernel, err := world.New(world.Config{ID: "hybrid", Spaces: []world.SpaceConfig{{
		ID: "overworld", Cell: "local", Bounds: bounds, ChunkSize: 8, IndexSize: 2,
		Mode: simulation.Hybrid, TickInterval: realtimeConfig.TickInterval, EventLimit: 64,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("overworld")
	runtime, err := profile.NewLocal(space, time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	realtime, err := mmo.New(runtime, realtimeConfig)
	if err != nil {
		t.Fatal(err)
	}
	strategyConfig := slg.DefaultConfig()
	strategyConfig.Bounds, strategyConfig.ChunkSize = bounds, 8
	strategy, err := slg.New(runtime, strategyConfig)
	if err != nil {
		t.Fatal(err)
	}

	city, err := strategy.AddCity(ctx, "north", "Harbor", foundation.Vec2{})
	if err != nil {
		t.Fatal(err)
	}
	player, err := realtime.Join(ctx, profile.JoinRequest{Name: "Pilot", Position: foundation.Vec2{X: 1}})
	if err != nil {
		t.Fatal(err)
	}
	cityOwner, cityOK := space.Owner(city)
	playerOwner, playerOK := space.Owner(player)
	if city == player || !cityOK || !playerOK || cityOwner.Cell != playerOwner.Cell {
		t.Fatalf("expected distinct entities in the shared Cell: city=%d/%+v player=%d/%+v",
			city, cityOwner, player, playerOwner)
	}

	scene, err := strategy.Camera(ctx, "north", slg.Camera{Bounds: bounds, Zoom: 0})
	if err != nil || len(scene.Entities) != 1 || scene.Entities[0].ID != city {
		t.Fatalf("strategy camera: entities=%+v error=%v", scene.Entities, err)
	}
	views, err := realtime.Observe(ctx, player, nil)
	if err != nil || len(views) != 1 || views[0].ID != player {
		t.Fatalf("realtime observer: entities=%+v error=%v", views, err)
	}
}
