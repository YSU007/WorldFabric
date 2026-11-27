package slg_test

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/slg"
)

type coverageRuntime struct {
	profile.PlanRuntime
	world              foundation.Bounds
	mask, exact, broad int
	unsupported        bool
	coverage           *interest.ChunkCoverage
}

func (r *coverageRuntime) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	r.broad++
	return r.PlanRuntime.Query(ctx, region)
}

func (r *coverageRuntime) QueryCandidates(ctx context.Context, regions []foundation.Bounds, kind string) ([]entity.View, error) {
	r.exact++
	full, err := interest.Rectangle(r.world)
	if err != nil {
		return nil, err
	}
	views, err := r.PlanRuntime.Query(ctx, full)
	return slices.DeleteFunc(views, func(view entity.View) bool {
		return view.Kind != kind && !slices.ContainsFunc(regions, func(region foundation.Bounds) bool {
			return region.Contains(view.Position)
		})
	}), err
}

func (r *coverageRuntime) QueryChunkCandidates(ctx context.Context, enclosing foundation.Bounds,
	coverage *interest.ChunkCoverage, kind string,
) ([]entity.View, error) {
	r.mask++
	r.coverage = coverage
	if r.unsupported {
		return nil, profile.ErrCandidateQueryUnsupported
	}
	full, err := interest.Rectangle(r.world)
	if err != nil {
		return nil, err
	}
	views, err := r.PlanRuntime.Query(ctx, full)
	return slices.DeleteFunc(views, func(view entity.View) bool {
		return view.Kind != kind && !(enclosing.Contains(view.Position) && coverage.Contains(view.Position))
	}), err
}

func TestLargeCameraCoveragePreservesExactScenes(t *testing.T) {
	ctx := context.Background()
	conf := slg.DefaultConfig()
	conf.Bounds = foundation.Bounds{Min: foundation.Vec2{X: -2048, Y: -2048}, Max: foundation.Vec2{X: 2048, Y: 2048}}
	w, err := world.New(world.Config{ID: "mask", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "one", Bounds: conf.Bounds, ChunkSize: 16, IndexSize: 8,
		Mode: simulation.EventDriven, TickInterval: time.Second, EventLimit: 32,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("space")
	start := time.Unix(100, 0).UTC()
	now := start
	conf.Now = func() time.Time { return now }
	local, err := profile.NewLocal(s, start)
	if err != nil {
		t.Fatal(err)
	}
	r := &coverageRuntime{PlanRuntime: local, world: conf.Bounds}
	g := game(t, r, conf)
	bitmapConfig := conf
	bitmapConfig.CameraChunkCoverage = true
	bitmap := game(t, r, bitmapConfig)
	blueTroop := troop(t, g, "blue", -1024)
	if err := g.March(ctx, "blue", slg.MarchRequest{
		ID: "crossing-large-mask", Troop: blueTroop, Speed: 2,
		Waypoints: []foundation.Vec2{{X: 1024}},
	}); err != nil {
		t.Fatal(err)
	}
	now = start.Add(768 * time.Second) // X=512, committed X=-1024.
	for i, point := range []foundation.Vec2{
		{X: -16}, {X: math.Nextafter(-16, math.Inf(-1))}, {X: 512},
		{X: -2048, Y: -2048}, {X: 2047, Y: 2047}, {X: 1024, Y: 1024},
	} {
		if _, err := g.AddResource(ctx, fmt.Sprintf("mine-%d", i), point, 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := g.AddCity(ctx, "red", "hidden", foundation.Vec2{X: -16}); err != nil {
		t.Fatal(err)
	}
	dot := func(point foundation.Vec2) slg.Camera {
		return slg.Camera{Bounds: foundation.Bounds{Min: point, Max: point}}
	}
	for _, count := range []int{512, 5000} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			requests := []slg.CameraRequest{
				{Actor: "blue", Camera: dot(foundation.Vec2{X: -16})},
				{Actor: "blue", Camera: dot(foundation.Vec2{X: math.Nextafter(-16, math.Inf(-1))})},
				{Actor: "blue", Camera: dot(foundation.Vec2{X: 512})},
				{Actor: "red", Camera: dot(foundation.Vec2{X: 512})},
				{Actor: "blue", Camera: slg.Camera{Chunks: []foundation.GridCoord{{X: -1}}, Zoom: 2}},
				{Actor: "blue", Camera: slg.Camera{
					Bounds: dot(foundation.Vec2{X: -16}).Bounds, Chunks: []foundation.GridCoord{{X: -2}},
				}},
				{Actor: "blue", Camera: dot(foundation.Vec2{X: -2048, Y: -2048})},
				{Actor: "blue", Camera: dot(foundation.Vec2{X: 2047, Y: 2047})},
				{Actor: "blue", Camera: dot(foundation.Vec2{X: 2048, Y: 2048})},
			}
			for len(requests) < count {
				i := len(requests)
				point := foundation.Vec2{X: 32 + float64(i%65)/8, Y: float64(i/65) / 8}
				requests = append(requests, slg.CameraRequest{Actor: "blue", Camera: dot(point)})
			}
			baseline, err := g.CameraSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, precise := range []*slg.Game{g, bitmap} {
				r.mask, r.exact, r.broad = 0, 0, 0
				if _, err := precise.CameraBatch(ctx, requests[:16]); err != nil || r.mask != 0 || r.exact != 1 || r.broad != 0 {
					t.Fatalf("small batch did not use the precise query: mask=%d exact=%d broad=%d, err=%v", r.mask, r.exact, r.broad, err)
				}
			}
			for _, policy := range []struct {
				name        string
				game        *slg.Game
				unsupported bool
				mask, broad int
			}{
				{name: "default", game: g, broad: 1},
				{name: "bitmap", game: bitmap, mask: 1},
				{name: "mixed workers", game: bitmap, unsupported: true, mask: 1, broad: 1},
			} {
				r.unsupported, r.mask, r.exact, r.broad = policy.unsupported, 0, 0, 0
				r.coverage = nil
				scenes, err := policy.game.CameraBatch(ctx, requests)
				if err != nil {
					t.Fatal(err)
				}
				if r.mask != policy.mask || r.exact != 0 || r.broad != policy.broad {
					t.Fatalf("%s query scope: mask=%d exact=%d broad=%d", policy.name, r.mask, r.exact, r.broad)
				}
				if policy.mask != 0 && (r.coverage == nil || len(r.coverage.Bits) != 8192 ||
					r.coverage.Contains(foundation.Vec2{X: 1024, Y: 1024}) || r.coverage.Contains(foundation.Vec2{X: -1024})) {
					t.Fatalf("%s did not construct the expected sparse coverage", policy.name)
				}
				for i, request := range requests {
					want, err := baseline.Camera(ctx, request.Actor, request.Camera)
					if err != nil || !reflect.DeepEqual(scenes[i], want) {
						t.Fatalf("camera %d mismatch with full observation, policy=%s: got=%+v want=%+v err=%v", i, policy.name, scenes[i], want, err)
					}
				}
				if got := scenes[2].Entities; len(got) != 2 || got[0].ID != blueTroop || got[0].Position.X != 512 ||
					len(scenes[3].Entities) != 1 || len(scenes[5].Entities) != 0 || len(scenes[8].Entities) != 0 {
					t.Fatalf("in-flight motion, fog, or exact grid/world edge was lost: %+v", scenes[:9])
				}
			}
		})
	}
}

func TestCameraCoverageBudgetPreservesAdmittedCameraRequests(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.ChunkSize = 0.01
	f.config.CameraChunkCoverage = true
	r := &coverageRuntime{PlanRuntime: f.local, world: f.config.Bounds}
	g := game(t, r, f.config)
	dot := func(x, y float64) slg.CameraRequest {
		point := foundation.Vec2{X: x, Y: y}
		return slg.CameraRequest{Actor: "blue", Camera: slg.Camera{Bounds: foundation.Bounds{Min: point, Max: point}}}
	}
	requests := []slg.CameraRequest{dot(0, 0), dot(-15, -7), dot(15, 7)}
	for i := range 256 {
		requests = append(requests, dot(float64(i+1)/100, 0))
	}
	id, err := g.AddResource(ctx, "mine", foundation.Vec2{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	scenes, err := g.CameraBatch(ctx, requests)
	if err != nil {
		t.Fatal(err)
	}
	if r.mask != 0 || r.exact != 0 || r.broad != 1 ||
		len(scenes) != len(requests) || len(scenes[0].Entities) != 1 || scenes[0].Entities[0].ID != id {
		t.Fatalf("mask budget did not fall back safely: mask=%d exact=%d full=%d scenes=%d", r.mask, r.exact, r.broad, len(scenes))
	}
}
