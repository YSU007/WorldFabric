package slg_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

var marchWall = []foundation.Bounds{{
	Min: foundation.Vec2{X: -0.5, Y: -1},
	Max: foundation.Vec2{X: 0.5, Y: 1},
}}

func setupRoutedMarch(t *testing.T) (*worldFixture, *slg.Game, foundation.EntityID) {
	t.Helper()
	f := fixture(t)
	navigation, err := movement.NewNavigator(field, marchWall, 0.25)
	if err != nil {
		t.Fatal(err)
	}
	f.config.Navigation = navigation
	g := game(t, f.local, f.config)
	return f, g, troop(t, g, "blue", -4)
}

func TestRoutedMarchDetoursAndCommitsAcrossCells(t *testing.T) {
	ctx := context.Background()
	f, g, id := setupRoutedMarch(t)
	request := slg.RouteRequest{ID: "detour", Troop: id, Destination: foundation.Vec2{X: 4}, Speed: 2}
	if err := g.MarchTo(ctx, "red", request); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("unauthorized march: %v", err)
	}
	if err := g.MarchTo(ctx, "blue", request); err != nil {
		t.Fatal(err)
	}
	initial := troopState(t, g, "blue", id)
	wall, err := movement.NewBarriers(field, marchWall)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Status != slg.Marching || len(initial.Waypoints) < 3 ||
		initial.Waypoints[len(initial.Waypoints)-1].Position != request.Destination {
		t.Fatalf("expected detour to destination: %+v", initial)
	}
	for i, next := range initial.Waypoints[1:] {
		if prev := initial.Waypoints[i]; !next.At.After(prev.At) || wall.Blocks(prev.Position, next.Position) {
			t.Fatalf("invalid routed segment %+v -> %+v", prev, next)
		}
		f.now = next.At
		if err := f.local.Advance(ctx); err != nil {
			t.Fatal(err)
		}
	}
	arrived := troopState(t, g, "blue", id)
	owner, ok := f.space.Owner(id)
	if arrived.Status != slg.Arrived || arrived.StoredPosition != request.Destination ||
		arrived.Version != initial.Version || !ok || owner.Cell != "east" || owner.Epoch != 2 {
		t.Fatalf("unexpected detour arrival: %+v, %+v", arrived, owner)
	}

	restarted := game(t, f.local, f.config)
	if err := restarted.MarchTo(ctx, "blue", request); err != nil {
		t.Fatalf("replay after Profile state loss: %v", err)
	}
	replay := troopState(t, restarted, "blue", id)
	if !reflect.DeepEqual(replay, arrived) {
		t.Fatalf("replay changed arrival: %+v -> %+v", arrived, replay)
	}
	request.Destination.Y++
	if err := restarted.MarchTo(ctx, "blue", request); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("changed destination with retained operation ID: %v", err)
	}
}

func TestRoutedRedirectUsesTheInterpolatedPosition(t *testing.T) {
	ctx := context.Background()
	f, g, id := setupRoutedMarch(t)
	toEast := slg.RouteRequest{ID: "east", Troop: id, Destination: foundation.Vec2{X: 4}}
	if err := g.MarchTo(ctx, "blue", toEast); err != nil {
		t.Fatal(err)
	}
	old := troopState(t, g, "blue", id)
	first := old.Waypoints[1]
	f.now = f.start.Add(first.At.Sub(f.start) / 2)
	inFlight := troopState(t, g, "blue", id)
	if inFlight.Position == inFlight.StoredPosition {
		t.Fatalf("expected fractional progress: %+v", inFlight)
	}
	blocked := slg.RouteRequest{ID: "redirect", Troop: id}
	if err := g.RedirectTo(ctx, "blue", blocked); !errors.Is(err, movement.ErrNoRoute) || !errors.Is(err, profile.ErrInput) {
		t.Fatalf("blocked destination: %v", err)
	}
	if current := troopState(t, g, "blue", id); !reflect.DeepEqual(current, inFlight) {
		t.Fatalf("unreachable route changed the existing plan: %+v", current)
	}
	home := slg.RouteRequest{ID: "redirect", Troop: id, Destination: foundation.Vec2{X: -6}}
	if err := g.RedirectTo(ctx, "blue", home); err != nil {
		t.Fatal(err)
	}
	new := troopState(t, g, "blue", id)
	if new.Version != old.Version+1 || len(new.Waypoints) != 2 || new.Waypoints[0].At != f.now ||
		new.Waypoints[0].Position != inFlight.Position || new.StoredPosition != inFlight.Position {
		t.Fatalf("reroute did not replace the original plan at the projected position: %+v", new)
	}
	f.now = new.ArrivalAt
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	f.now = old.ArrivalAt
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	arrived := troopState(t, g, "blue", id)
	owner, ok := f.space.Owner(id)
	if arrived.Status != slg.Arrived || arrived.StoredPosition != home.Destination ||
		!ok || owner.Cell != "west" || owner.Epoch != 1 {
		t.Fatalf("superseded timers also advanced the entity: %+v, %+v", arrived, owner)
	}
}
