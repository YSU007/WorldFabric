package slg_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

func requireMarchWaypoints(t *testing.T, state slg.TroopState, expected ...movement.Waypoint) {
	t.Helper()
	if !reflect.DeepEqual(state.Waypoints, expected) {
		t.Fatalf("waypoints = %+v, want %+v", state.Waypoints, expected)
	}
}

func TestMarchPauseResumePreservesRemainingLegs(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	g := game(t, f.local, f.config)
	id := troop(t, g, "blue", -4)
	turn := foundation.Vec2{X: 4}
	destination := foundation.Vec2{X: 4, Y: 4}
	if err := g.March(ctx, "blue", slg.MarchRequest{ID: "route", Troop: id, Speed: 2,
		Waypoints: []foundation.Vec2{{}, turn, destination}}); err != nil {
		t.Fatal(err)
	}

	f.now = f.start.Add(time.Second)
	pause := slg.MarchControlRequest{ID: "pause", Troop: id}
	if err := g.Pause(ctx, "red", pause); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("foreign pause = %v", err)
	}
	if err := g.Pause(ctx, "blue", pause); err != nil {
		t.Fatal(err)
	}
	frozen := foundation.Vec2{X: -2}
	paused := troopState(t, g, "blue", id)
	if paused.Status != slg.Paused || paused.Version != 2 || !paused.ArrivalAt.IsZero() ||
		paused.Position != frozen || paused.StoredPosition != frozen || len(paused.Waypoints) != 4 {
		t.Fatalf("paused route = %+v", paused)
	}
	requireMarchWaypoints(t, paused,
		movement.Waypoint{Position: frozen, At: f.now},
		movement.Waypoint{At: f.start.Add(2 * time.Second)},
		movement.Waypoint{Position: turn, At: f.start.Add(4 * time.Second)},
		movement.Waypoint{Position: destination, At: f.start.Add(6 * time.Second)},
	)
	stored, err := f.local.View(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var legacyReader struct {
		Version   uint64              `json:"version"`
		Status    slg.MarchStatus     `json:"status"`
		ArrivalAt time.Time           `json:"arrival_at"`
		Waypoints []movement.Waypoint `json:"waypoints"`
	}
	if err := json.Unmarshal(stored.Components[slg.RouteKey], &legacyReader); err != nil {
		t.Fatal(err)
	}
	if legacyReader.Status != slg.Stopped || legacyReader.Version != paused.Version ||
		!legacyReader.ArrivalAt.IsZero() || len(legacyReader.Waypoints) != 0 || stored.Position != frozen {
		t.Fatalf("old reader will not see a valid stopped route: %+v at %+v", legacyReader, stored.Position)
	}

	f.now = f.start.Add(10 * time.Second)
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	if tick, logical := f.space.Time(); tick != 0 || logical != 0 {
		t.Fatalf("pause left an original waypoint timer: tick=%d time=%d", tick, logical)
	}
	// Recreate the Profile so the resume and pause replay need the saved route.
	g = game(t, f.local, f.config)
	if err := g.Pause(ctx, "blue", pause); err != nil {
		t.Fatalf("duplicate pause after the old arrival = %v", err)
	}
	if held := troopState(t, g, "blue", id); !reflect.DeepEqual(held, paused) {
		t.Fatalf("elapsed time or pause replay changed the frozen route: %+v -> %+v", paused, held)
	}
	if err := g.Resume(ctx, "blue", pause); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("reuse of the pause ID to resume = %v", err)
	}

	resume := slg.MarchControlRequest{ID: "resume", Troop: id}
	if err := g.Resume(ctx, "red", resume); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("foreign resume = %v", err)
	}
	if err := g.Resume(ctx, "blue", resume); err != nil {
		t.Fatal(err)
	}
	resumed := troopState(t, g, "blue", id)
	arrival := f.start.Add(15 * time.Second)
	if resumed.Status != slg.Marching || resumed.Version != 3 || resumed.Position != frozen ||
		resumed.StoredPosition != frozen || !resumed.ArrivalAt.Equal(arrival) {
		t.Fatalf("resumed route = %+v", resumed)
	}
	requireMarchWaypoints(t, resumed,
		movement.Waypoint{Position: frozen, At: f.start.Add(10 * time.Second)},
		movement.Waypoint{At: f.start.Add(11 * time.Second)},
		movement.Waypoint{Position: turn, At: f.start.Add(13 * time.Second)},
		movement.Waypoint{Position: destination, At: arrival},
	)
	g = game(t, f.local, f.config)
	if err := g.Resume(ctx, "blue", resume); err != nil {
		t.Fatalf("duplicate resume through the saved route = %v", err)
	}
	if replay := troopState(t, g, "blue", id); !reflect.DeepEqual(replay, resumed) {
		t.Fatalf("duplicate resume changed the route: %+v -> %+v", resumed, replay)
	}

	f.now = f.start.Add(11 * time.Second)
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	owner, found := f.space.Owner(id)
	if tick, logical := f.space.Time(); tick != 1 || logical != foundation.SimTime(11*time.Second) ||
		!found || owner.Cell != "east" || owner.Epoch != 2 {
		t.Fatalf("resumed shared-edge waypoint: tick=%d time=%d owner=%+v found=%v", tick, logical, owner, found)
	}
	f.now = f.start.Add(12 * time.Second)
	between := troopState(t, g, "blue", id)
	if between.StoredPosition != (foundation.Vec2{}) || between.Position != (foundation.Vec2{X: 2}) {
		t.Fatalf("resumed trajectory did not interpolate from the shifted waypoint: %+v", between)
	}

	for _, deadline := range []time.Time{f.start.Add(13 * time.Second), arrival} {
		f.now = deadline
		if err := f.local.Advance(ctx); err != nil {
			t.Fatal(err)
		}
	}
	final := troopState(t, g, "blue", id)
	if final.Status != slg.Arrived || final.Version != 3 || final.StoredPosition != destination ||
		!final.ArrivalAt.Equal(arrival) || len(final.Waypoints) != 0 {
		t.Fatalf("resumed arrival = %+v", final)
	}
}

func TestMarchChangeSpeedReplacesOnlyRemainingLegs(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	g := game(t, f.local, f.config)
	id := troop(t, g, "blue", -4)
	turn := foundation.Vec2{X: 4}
	destination := foundation.Vec2{X: 4, Y: 4}
	if err := g.March(ctx, "blue", slg.MarchRequest{ID: "old", Troop: id, Speed: 2,
		Waypoints: []foundation.Vec2{{}, turn, destination}}); err != nil {
		t.Fatal(err)
	}

	// Re-encode only the original persisted route fields. Keep the original
	// timer group in place so later assertions also detect a stale deadline.
	view, err := f.local.View(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var legacy struct {
		Version      uint64              `json:"version"`
		Status       slg.MarchStatus     `json:"status"`
		ArrivalAt    time.Time           `json:"arrival_at"`
		Waypoints    []movement.Waypoint `json:"waypoints"`
		LastActionID string              `json:"last_action_id"`
		LastDigest   string              `json:"last_digest"`
	}
	if err := json.Unmarshal(view.Components[slg.RouteKey], &legacy); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.local.Apply(ctx, "legacy-route-component", entity.Command{
		Target: id, Kind: entity.SetComponent, Key: slg.RouteKey, Component: entity.Component{Public: true, Data: raw},
	}); err != nil {
		t.Fatal(err)
	}

	f.now = f.start.Add(2 * time.Second)
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(3 * time.Second)
	slow := slg.MarchSpeedRequest{ID: "slow", Troop: id, Speed: 1}
	initial := troopState(t, g, "blue", id)
	if err := g.ChangeSpeed(ctx, "red", slow); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("foreign speed change = %v", err)
	}
	for _, speed := range []float64{0, -1, math.Inf(1), math.NaN(), f.config.MaxMarchSpeed + 1} {
		invalid := slow
		invalid.Speed = speed
		if err := g.ChangeSpeed(ctx, "blue", invalid); !errors.Is(err, profile.ErrInput) {
			t.Errorf("invalid speed %v accepted with %v", speed, err)
		}
	}
	if current := troopState(t, g, "blue", id); !reflect.DeepEqual(current, initial) {
		t.Fatalf("invalid or unauthorized change rewrote the original route: %+v -> %+v", initial, current)
	}

	if err := g.ChangeSpeed(ctx, "blue", slow); err != nil {
		t.Fatal(err)
	}
	slowed := troopState(t, g, "blue", id)
	anchor := foundation.Vec2{X: 2}
	slowArrival := f.start.Add(9 * time.Second)
	if slowed.Status != slg.Marching || slowed.Version != 2 || slowed.StoredPosition != anchor ||
		slowed.Position != anchor || !slowed.ArrivalAt.Equal(slowArrival) {
		t.Fatalf("slow route = %+v", slowed)
	}
	requireMarchWaypoints(t, slowed,
		movement.Waypoint{Position: anchor, At: f.now},
		movement.Waypoint{Position: turn, At: f.start.Add(5 * time.Second)},
		movement.Waypoint{Position: destination, At: slowArrival},
	)
	g = game(t, f.local, f.config)
	changed := slow
	changed.Speed = 2
	if err := g.ChangeSpeed(ctx, "blue", changed); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("saved speed action reused with a different speed = %v", err)
	}
	if err := g.ChangeSpeed(ctx, "blue", slow); err != nil {
		t.Fatalf("saved speed action replay = %v", err)
	}

	f.now = f.start.Add(5 * time.Second)
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	if tick, logical := f.space.Time(); tick != 2 || logical != foundation.SimTime(5*time.Second) {
		t.Fatalf("old intermediate waypoint still scheduled: tick=%d time=%d", tick, logical)
	}
	f.now = f.start.Add(6 * time.Second)
	afterOldArrival := troopState(t, g, "blue", id)
	newAnchor := foundation.Vec2{X: 4, Y: 1}
	if afterOldArrival.Status != slg.Marching || afterOldArrival.Position != newAnchor ||
		afterOldArrival.StoredPosition != turn {
		t.Fatalf("speed change lost the projected route at the old arrival: %+v", afterOldArrival)
	}

	fast := slg.MarchSpeedRequest{ID: "fast", Troop: id, Speed: 2}
	if err := g.ChangeSpeed(ctx, "blue", fast); err != nil {
		t.Fatal(err)
	}
	accelerated := troopState(t, g, "blue", id)
	fastArrival := f.start.Add(7500 * time.Millisecond)
	if accelerated.Version != 3 || accelerated.StoredPosition != newAnchor || !accelerated.ArrivalAt.Equal(fastArrival) {
		t.Fatalf("fast route = %+v", accelerated)
	}
	requireMarchWaypoints(t, accelerated,
		movement.Waypoint{Position: newAnchor, At: f.now},
		movement.Waypoint{Position: destination, At: fastArrival},
	)
	f.now = fastArrival
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	f.now = slowArrival
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	if tick, logical := f.space.Time(); tick != 3 || logical != foundation.SimTime(7500*time.Millisecond) {
		t.Fatalf("a replaced arrival still fired: tick=%d time=%d", tick, logical)
	}
	if final := troopState(t, g, "blue", id); final.Status != slg.Arrived || final.StoredPosition != destination ||
		final.Version != 3 || !final.ArrivalAt.Equal(fastArrival) {
		t.Fatalf("arrival after two speed changes = %+v", final)
	}
}

func TestMarchControlsRejectNoRemainderAndStopDiscardsPausedRoute(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	g := game(t, f.local, f.config)
	id := troop(t, g, "blue", -4)
	pause := slg.MarchControlRequest{ID: "pause", Troop: id}
	resume := slg.MarchControlRequest{ID: "resume", Troop: id}
	speed := slg.MarchSpeedRequest{ID: "speed", Troop: id, Speed: 1}
	if err := g.Resume(ctx, "blue", resume); !errors.Is(err, slg.ErrMarch) {
		t.Fatalf("resume idle troop = %v", err)
	}
	if err := g.March(ctx, "blue", slg.MarchRequest{ID: "finish", Troop: id, Speed: 2,
		Waypoints: []foundation.Vec2{{X: -2}}}); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(time.Second)
	// The scheduled arrival is still queued, but interpolation already has no
	// remaining distance. A control must not replace it with an empty plan.
	before := troopState(t, g, "blue", id)
	if err := g.Pause(ctx, "blue", pause); !errors.Is(err, slg.ErrMarch) {
		t.Fatalf("pause at a queued arrival = %v", err)
	}
	if err := g.ChangeSpeed(ctx, "blue", speed); !errors.Is(err, slg.ErrMarch) {
		t.Fatalf("speed change at a queued arrival = %v", err)
	}
	if current := troopState(t, g, "blue", id); !reflect.DeepEqual(current, before) {
		t.Fatalf("failed control changed queued arrival: %+v", current)
	}
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	if final := troopState(t, g, "blue", id); final.Status != slg.Arrived || final.StoredPosition.X != -2 {
		t.Fatalf("original arrival = %+v", final)
	}

	if err := g.March(ctx, "blue", slg.MarchRequest{ID: "restart", Troop: id, Speed: 2,
		Waypoints: []foundation.Vec2{{X: 6}}}); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(2 * time.Second)
	if err := g.Pause(ctx, "blue", pause); err != nil {
		t.Fatal(err)
	}
	stop := slg.StopRequest{ID: "discard", Troop: id}
	if err := g.Stop(ctx, "blue", stop); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(10 * time.Second)
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	discarded := troopState(t, g, "blue", id)
	if discarded.Status != slg.Stopped || discarded.Version != 4 || discarded.StoredPosition != (foundation.Vec2{}) ||
		discarded.Position != discarded.StoredPosition || len(discarded.Waypoints) != 0 || !discarded.ArrivalAt.IsZero() {
		t.Fatalf("stop did not discard the paused route: %+v", discarded)
	}
	if err := g.Resume(ctx, "blue", resume); !errors.Is(err, slg.ErrMarch) {
		t.Fatalf("resume discarded route = %v", err)
	}
	if tick, logical := f.space.Time(); tick != 1 || logical != foundation.SimTime(time.Second) {
		t.Fatalf("discarded timers still fired: tick=%d time=%d", tick, logical)
	}
}
