package slg_test

import (
	"context"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/slg"
)

func BenchmarkCameraObservation(b *testing.B) {
	ctx := context.Background()
	g, requests := benchmarkCameraGame(ctx, b)

	b.Run("individual", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(requests)), "cameras/op")
		for range b.N {
			for _, req := range requests {
				if _, err := g.Camera(ctx, req.Actor, req.Camera); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("batch", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(requests)), "cameras/op")
		for range b.N {
			if _, err := g.CameraBatch(ctx, requests); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchmarkCameraGame(ctx context.Context, b *testing.B) (*slg.Game, []slg.CameraRequest) {
	b.Helper()
	const entities, marching, cameras = 4096, 256, 96
	const worldEdge, chunkSize = 4096, 16
	bounds := foundation.Bounds{Max: foundation.Vec2{X: worldEdge, Y: worldEdge}}
	engine, err := world.New(world.Config{ID: "bench-slg", Spaces: []world.SpaceConfig{{
		ID: "world", Cell: "world", Bounds: bounds, ChunkSize: chunkSize, IndexSize: chunkSize,
		Mode: simulation.EventDriven, TickInterval: time.Second, EventLimit: marching,
	}}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := engine.Space("world")
	now := time.Unix(100, 0).UTC()
	local, err := profile.NewLocal(space, now)
	if err != nil {
		b.Fatal(err)
	}
	cfg := slg.DefaultConfig()
	cfg.Bounds, cfg.ChunkSize, cfg.Now = bounds, chunkSize, func() time.Time { return now }
	game, err := slg.New(local, cfg)
	if err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1971))
	point := func() foundation.Vec2 {
		return foundation.Vec2{X: float64(rng.Intn(worldEdge)), Y: float64(rng.Intn(worldEdge))}
	}

	for i := range entities {
		pos := point()
		owner := []string{"blue", "red"}[i%2]
		if i < marching {
			id, err := game.AddTroop(ctx, owner, "march", pos, 20)
			if err != nil {
				b.Fatal(err)
			}
			dest := foundation.Vec2{X: float64((int(pos.X) + 100) % worldEdge), Y: pos.Y}
			if err := game.March(ctx, owner, slg.MarchRequest{
				ID: "march", Troop: id, Waypoints: []foundation.Vec2{dest},
			}); err != nil {
				b.Fatal(err)
			}
		} else if i%5 == 1 {
			if _, err := game.AddCity(ctx, owner, "town", pos); err != nil {
				b.Fatal(err)
			}
		} else if _, err := game.AddResource(ctx, "stone", pos, 50); err != nil {
			b.Fatal(err)
		}
	}
	now = now.Add(5 * time.Second)

	requests := make([]slg.CameraRequest, cameras)
	for i := range requests {
		center := point()
		zoom := i % 3
		radius := float64(int(16) << uint(zoom))
		camera := slg.Camera{Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: center.X - radius, Y: center.Y - radius},
			Max: foundation.Vec2{X: center.X + radius, Y: center.Y + radius},
		}, Zoom: zoom}
		if zoom == 1 {
			coord, err := foundation.LocateGrid(center, chunkSize)
			if err != nil {
				b.Fatal(err)
			}
			camera.Chunks = []foundation.GridCoord{coord}
		}
		requests[i] = slg.CameraRequest{Actor: []string{"blue", "red"}[i%2], Camera: camera}
	}
	return game, requests
}

func BenchmarkLocalCameraCandidates(b *testing.B) {
	ctx := context.Background()
	const worldEdge, chunkSize = 2048, 16
	bounds := foundation.Bounds{Max: foundation.Vec2{X: worldEdge, Y: worldEdge}}
	kernel, err := world.New(world.Config{ID: "bench-local-slg", Spaces: []world.SpaceConfig{{
		ID: "world", Cell: "world", Bounds: bounds, ChunkSize: chunkSize, IndexSize: chunkSize,
		Mode: simulation.EventDriven, TickInterval: time.Second, EventLimit: 16,
	}}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := kernel.Space("world")
	now := time.Unix(100, 0).UTC()
	local, err := profile.NewLocal(space, now)
	if err != nil {
		b.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize, config.Now = bounds, chunkSize, func() time.Time { return now }
	indexed, err := slg.New(local, config)
	if err != nil {
		b.Fatal(err)
	}
	fallback, err := slg.New(struct{ profile.PlanRuntime }{local}, config)
	if err != nil {
		b.Fatal(err)
	}
	// A deterministic 128 by 64 grid places 8,192 static entities in the world.
	for x := 8; x < worldEdge; x += 16 {
		for y := 8; y < worldEdge; y += 32 {
			position := foundation.Vec2{X: float64(x), Y: float64(y)}
			if _, err := indexed.AddResource(ctx, "ore", position, 10); err != nil {
				b.Fatal(err)
			}
		}
	}
	moving, err := indexed.AddTroop(ctx, "blue", "scouts", foundation.Vec2{X: 900, Y: 1024}, 20)
	if err != nil {
		b.Fatal(err)
	}
	if err := indexed.March(ctx, "blue", slg.MarchRequest{
		ID: "camera-crossing", Troop: moving, Speed: 4, Waypoints: []foundation.Vec2{{X: 1148, Y: 1024}},
	}); err != nil {
		b.Fatal(err)
	}
	now = now.Add(31 * time.Second)
	camera := slg.Camera{Bounds: foundation.Bounds{
		Min: foundation.Vec2{X: 1000, Y: 1000}, Max: foundation.Vec2{X: 1048, Y: 1048},
	}}
	want, err := fallback.Camera(ctx, "blue", camera)
	if err != nil {
		b.Fatal(err)
	}
	got, err := indexed.Camera(ctx, "blue", camera)
	projected, found := viewByID(got.Entities, moving)
	if err != nil || !reflect.DeepEqual(got, want) || len(got.Entities) <= 1 || !found || projected.Position.X != 1024 {
		b.Fatalf("candidate and full-scan camera scenes must contain the same static entities and projected troop: indexed=%+v fallback=%+v err=%v", got, want, err)
	}

	for _, variant := range []struct {
		name string
		game *slg.Game
	}{
		{"indexed", indexed},
		{"full-scan", fallback},
	} {
		b.Run(variant.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if _, err := variant.game.Camera(ctx, "blue", camera); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
