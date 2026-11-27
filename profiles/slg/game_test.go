package slg_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/slg"
)

var field = foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -8}, Max: foundation.Vec2{X: 16, Y: 8}}

type worldFixture struct {
	start  time.Time
	now    time.Time
	space  *world.Space
	local  *profile.Local
	config slg.Config
}

func fixture(t *testing.T) *worldFixture {
	t.Helper()
	west, east := field, field
	west.Max.X, east.Min.X = 0, 0
	engine, err := world.New(world.Config{ID: "slg", Spaces: []world.SpaceConfig{{
		ID: "map", Bounds: field, Cells: []partition.Cell{{ID: "west", Bounds: west}, {ID: "east", Bounds: east}},
		ChunkSize: 4, IndexSize: 2, GhostMargin: 1, Mode: simulation.EventDriven, TickInterval: time.Second, EventLimit: 24,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := engine.Space("map")
	start := time.Unix(100, 0).UTC()
	local, err := profile.NewLocal(space, start)
	if err != nil {
		t.Fatal(err)
	}
	f := &worldFixture{start: start, now: start, space: space, local: local, config: slg.DefaultConfig()}
	f.config.Bounds, f.config.ChunkSize, f.config.Now = field, 4, func() time.Time { return f.now }
	return f
}

func game(t *testing.T, runtime profile.PlanRuntime, config slg.Config) *slg.Game {
	t.Helper()
	result, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func troop(t *testing.T, g *slg.Game, owner string, x float64) foundation.EntityID {
	t.Helper()
	id, err := g.AddTroop(context.Background(), owner, "scouts", foundation.Vec2{X: x}, 25)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func troopState(t *testing.T, g *slg.Game, owner string, id foundation.EntityID) slg.TroopState {
	t.Helper()
	result, err := g.Troop(context.Background(), owner, id)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestMarchProjectsBetweenAnchorsAndReplacesOldArrival(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	g := game(t, f.local, f.config)
	id := troop(t, g, "blue", -4)
	original := slg.MarchRequest{ID: "route-1", Troop: id, Speed: 2, Waypoints: []foundation.Vec2{{}, {X: 4}}}
	if err := g.March(ctx, "blue", original); err != nil {
		t.Fatal(err)
	}
	initial := troopState(t, g, "blue", id)
	if initial.Status != slg.Marching || initial.Version != 1 || !initial.ArrivalAt.Equal(f.start.Add(4*time.Second)) {
		t.Fatalf("initial march = %+v", initial)
	}
	f.now = f.start.Add(time.Second)
	inside := foundation.Bounds{Min: foundation.Vec2{X: -2.5, Y: -1}, Max: foundation.Vec2{X: -1.5, Y: 1}}
	scene, err := g.Camera(ctx, "blue", slg.Camera{Bounds: inside, Zoom: 0})
	if err != nil || len(scene.Entities) != 1 || scene.Entities[0].ID != id ||
		scene.Entities[0].Position.X != -2 || len(scene.Entities[0].Components[slg.RouteKey]) > 0 {
		t.Fatalf("camera lost troop between anchors or leaked route: %+v, %v", scene, err)
	}
	if state := troopState(t, g, "blue", id); state.StoredPosition.X != -4 || state.Position.X != -2 {
		t.Fatalf("time projection did not remain separate from authority: %+v", state)
	}

	f.now = f.start.Add(2 * time.Second)
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	east, found := f.space.Owner(id)
	if !found || east.Cell != "east" || east.Epoch != 2 {
		t.Fatalf("waypoint did not trigger authority migration: %+v, %v", east, found)
	}
	f.now = f.start.Add(2500 * time.Millisecond)
	redirect := slg.MarchRequest{ID: "route-2", Troop: id, Speed: 1, Waypoints: []foundation.Vec2{{X: -4}}}
	if err := g.Redirect(ctx, "blue", redirect); err != nil {
		t.Fatal(err)
	}
	redirected := troopState(t, g, "blue", id)
	if redirected.Version != 2 || redirected.StoredPosition.X != 1 || !redirected.ArrivalAt.Equal(f.start.Add(7500*time.Millisecond)) {
		t.Fatalf("redirected path should continue from interpolation: %+v", redirected)
	}
	if err := g.March(ctx, "blue", original); err != nil {
		t.Fatalf("old accepted ID could not be replayed after redirect: %v", err)
	}
	f.now = f.start.Add(4 * time.Second)
	if state := troopState(t, g, "blue", id); state.Status != slg.Marching || state.Position.X != -0.5 || state.StoredPosition.X != 1 {
		t.Fatalf("replaced arrival became active: %+v", state)
	}
	f.now = redirected.ArrivalAt
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	state := troopState(t, g, "blue", id)
	_, logical := f.space.Time()
	west, _ := f.space.Owner(id)
	if state.Status != slg.Arrived || state.Version != 2 || state.StoredPosition.X != -4 || west.Cell != "west" ||
		west.Epoch != 3 || logical != foundation.SimTime(7500*time.Millisecond) {
		t.Fatalf("redirected arrival = %+v, owner=%+v, logical=%d", state, west, logical)
	}
}

func TestStopCancelsArrivalAndOwnerControlsMarch(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	g := game(t, f.local, f.config)
	id := troop(t, g, "blue", -4)
	req := slg.MarchRequest{ID: "path", Troop: id, Speed: 3, Waypoints: []foundation.Vec2{{X: 8}}}
	if err := g.March(ctx, "red", req); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("foreign march = %v", err)
	}
	if err := g.March(ctx, "blue", req); err != nil {
		t.Fatal(err)
	}
	f.now = f.start.Add(time.Second)
	stop := slg.StopRequest{ID: "pause", Troop: id}
	if err := g.Stop(ctx, "blue", stop); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.local.Advance(ctx); err != nil {
			t.Fatal(err)
		}
	}
	f.now = f.start.Add(12 * time.Second)
	state := troopState(t, g, "blue", id)
	if state.Status != slg.Stopped || state.Version != 2 || state.Position.X != -1 || state.StoredPosition.X != -1 {
		t.Fatalf("cancelled march still advanced: %+v", state)
	}
	if tick, _ := f.space.Time(); tick != 0 {
		t.Fatalf("cancelled timer still caused a logical event: %d", tick)
	}
}

type wrappedRuntime struct {
	profile.PlanRuntime
	submit func(context.Context, simulation.Plan) error
}

func (r wrappedRuntime) SubmitPlan(ctx context.Context, plan simulation.Plan) error {
	return r.submit(ctx, plan)
}

func TestMarchPlanPreservesPreparedCASAcrossAmbiguousReply(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	lost := errors.New("lost accepted plan reply")
	var first simulation.Plan
	calls := 0
	runtime := wrappedRuntime{PlanRuntime: f.local, submit: func(ctx context.Context, plan simulation.Plan) error {
		calls++
		if calls == 1 {
			first = plan
			if err := f.local.SubmitPlan(ctx, plan); err != nil {
				t.Fatal(err)
			}
			return lost
		}
		if !reflect.DeepEqual(first, plan) {
			t.Fatalf("replay computed another operation: %+v, first %+v", plan, first)
		}
		return f.local.SubmitPlan(ctx, plan)
	}}
	g := game(t, runtime, f.config)
	id := troop(t, g, "blue", 0)
	req := slg.MarchRequest{ID: "retry", Troop: id, Waypoints: []foundation.Vec2{{X: 4}}}
	if err := g.March(ctx, "blue", req); !errors.Is(err, lost) || first.Command.ExpectedViewVersion == 0 {
		t.Fatalf("first attempt = %v, command=%+v", err, first.Command)
	}
	f.now = f.start.Add(time.Second)
	if err := g.March(ctx, "blue", req); err != nil {
		t.Fatal(err)
	}
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	fresh := game(t, f.local, f.config)
	if err := fresh.March(ctx, "blue", req); err != nil {
		t.Fatalf("persisted arrival forgot accepted ID: %v", err)
	}
	req.Speed = 2
	if err := fresh.March(ctx, "blue", req); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("persisted ID accepted different speed: %v", err)
	}
	if final := troopState(t, fresh, "blue", id); final.Version != 1 || final.Status != slg.Arrived || calls != 2 {
		t.Fatalf("duplicate settled again: final=%+v, submits=%d", final, calls)
	}
}

func TestMarchRejectsStaleRouteAdmission(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	dispute := true
	runtime := wrappedRuntime{PlanRuntime: f.local, submit: func(ctx context.Context, plan simulation.Plan) error {
		if dispute {
			dispute = false
			if err := f.local.Apply(ctx, "external", entity.Command{
				Target: plan.Command.Target, Kind: entity.SetComponent, Key: slg.UnitsKey,
				Component: entity.Component{Public: true, Data: []byte("23")},
			}); err != nil {
				t.Fatal(err)
			}
		}
		return f.local.SubmitPlan(ctx, plan)
	}}
	g := game(t, runtime, f.config)
	id := troop(t, g, "blue", 0)
	req := slg.MarchRequest{ID: "stale", Troop: id, Waypoints: []foundation.Vec2{{X: 4}}}
	if err := g.March(ctx, "blue", req); !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("stale march was admitted: %v", err)
	}
	if err := f.local.Advance(ctx); err != nil {
		t.Fatal(err)
	}
	if state := troopState(t, g, "blue", id); state.Status != slg.Idle || state.Units != 23 || state.Version != 0 {
		t.Fatalf("failed plan partially applied: %+v", state)
	}
	req.ID = "fresh"
	if err := g.March(ctx, "blue", req); err != nil {
		t.Fatal(err)
	}
}
