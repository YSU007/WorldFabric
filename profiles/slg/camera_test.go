package slg_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

func TestCameraFogAndStableChunksBeforeProjection(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.Levels[7] = slg.LOD{Components: []string{slg.AmountKey, slg.OwnerKey, slg.RouteKey}}
	g := game(t, f.local, f.config)
	blue, err := g.AddCity(ctx, "blue", "port", foundation.Vec2{X: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.AddCity(ctx, "red", "hidden port", foundation.Vec2{X: 2}); err != nil {
		t.Fatal(err)
	}
	neutral, err := g.AddResource(ctx, "iron", foundation.Vec2{X: 3}, 120)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.AddResource(ctx, "outside viewport", foundation.Vec2{X: -3}, 220); err != nil {
		t.Fatal(err)
	}
	own := troop(t, g, "blue", -1)
	troop(t, g, "red", 2)
	if err := g.March(ctx, "blue", slg.MarchRequest{ID: "moving", Troop: own, Speed: 2,
		Waypoints: []foundation.Vec2{{X: 3}},
	}); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(time.Second)
	req := slg.Camera{Bounds: field, Chunks: []foundation.GridCoord{{}}, Zoom: 0}
	detail, err := g.Camera(ctx, "blue", req)
	if err != nil || len(detail.Entities) != 3 || detail.Entities[0].ID != blue ||
		detail.Entities[1].ID != neutral || detail.Entities[2].ID != own || detail.Entities[2].Position.X != 1 {
		t.Fatalf("detailed viewport = %+v, %v", detail, err)
	}
	if string(detail.Entities[1].Components[slg.AmountKey]) != "120" {
		t.Fatalf("detailed resource projection = %+v", detail.Entities[1])
	}
	req.Zoom = 1
	overview, err := g.Camera(ctx, "blue", req)
	if err != nil || len(overview.Entities) != 3 ||
		overview.Entities[1].Components[slg.AmountKey] != nil {
		t.Fatalf("overview contains level-zero details: %+v, %v", overview, err)
	}
	req.Zoom = 7
	custom, err := g.Camera(ctx, "blue", req)
	if err != nil || len(custom.Entities) != 3 || custom.Entities[0].Components[slg.OwnerKey] != nil ||
		custom.Entities[2].Components[slg.RouteKey] != nil {
		t.Fatalf("configured projection disclosed routing metadata: %+v, %v", custom, err)
	}
	req.Zoom = 2
	aggregate, err := g.Camera(ctx, "blue", req)
	want := []slg.ChunkSummary{{Cities: 1, Resources: 1, Troops: 1}}
	if err != nil || len(aggregate.Entities) != 0 || !reflect.DeepEqual(aggregate.Chunks, want) {
		t.Fatalf("chunk interest counted hidden or misplaced entities: %+v, %v", aggregate, err)
	}
	req.Bounds.Max.X = 2
	aggregate, err = g.Camera(ctx, "blue", req)
	want[0].Resources = 0
	if err != nil || !reflect.DeepEqual(aggregate.Chunks, want) {
		t.Fatalf("Bounds intersected with Chunk interest = %+v, %v", aggregate, err)
	}
}

func TestBattleSettlesUnderTargetAuthorityAndAppliesFog(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	g := game(t, f.local, f.config)
	attacker, defender := troop(t, g, "blue", -1), troop(t, g, "red", 1)
	req := slg.BattleRequest{ID: "cross-cell-raid", Troop: attacker, Target: defender}
	if err := g.Battle(ctx, "blue", req); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("battle targeted hidden defender: %v", err)
	}
	scouted := f.config
	scouted.Visibility = func(_ string, view entity.View) bool { return view.ID == defender }
	open := game(t, f.local, scouted)
	for range 2 {
		if err := open.Battle(ctx, "blue", req); err != nil {
			t.Fatal(err)
		}
	}
	a, d := troopState(t, g, "blue", attacker), troopState(t, g, "red", defender)
	if a.Units != 25 || d.Units != 15 || a.ViewVersion != 1 || d.ViewVersion != 2 {
		t.Fatalf("battle expected a single defender write: attacker=%+v defender=%+v", a, d)
	}
	req.ID = "foreign-source"
	if err := open.Battle(ctx, "red", req); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("battle used another owner's attacker: %v", err)
	}
}
