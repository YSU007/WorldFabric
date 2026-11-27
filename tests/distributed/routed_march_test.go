package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGRoutedMarchDetoursAndSettlesAcrossWorkers(t *testing.T) {
	wall := foundation.Bounds{
		Min: foundation.Vec2{X: -.5, Y: -1},
		Max: foundation.Vec2{X: .5, Y: 1},
	}
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.MotionBarriers = []foundation.Bounds{wall}
	})
	store := geometryAuthorityStore(c)
	stored, err := store.Topology(c.ctx)
	if err != nil || !reflect.DeepEqual(stored.MotionBarriers, c.config.MotionBarriers) {
		t.Fatalf("persisted Worker barriers disagree with navigation geometry: %+v, %v", stored.MotionBarriers, err)
	}
	obstacles, err := movement.NewBarriers(c.config.Bounds, stored.MotionBarriers)
	if err != nil {
		t.Fatal(err)
	}
	nav, err := movement.NewNavigator(c.config.Bounds, stored.MotionBarriers, .25)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize, config.Navigation = c.config.Bounds, c.config.ChunkSize, nav
	departure := time.Now().UTC().Add(400 * time.Millisecond)
	config.Now = func() time.Time { return departure }
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	const alliance = "blue"
	start, goal := foundation.Vec2{X: -4}, foundation.Vec2{X: 4}
	troop, err := game.AddTroop(c.ctx, alliance, "Detour scouts", start, 12)
	if err != nil {
		t.Fatal(err)
	}
	initial := failoverRecord(t, c.ctx, store, troop)
	requireAuthority(t, initial.Authority, troop, "west", 1)
	if initial.Fencing == "" || !obstacles.Blocks(start, goal) {
		t.Fatal("fixture did not have an active western authority and a wall on the direct route")
	}
	request := slg.RouteRequest{ID: "native-detour", Troop: troop, Destination: goal, Speed: 4}
	if err := game.MarchTo(c.ctx, "rival", request); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("non-owner was able to plan another alliance's march: %v", err)
	}
	if denied := failoverRecord(t, c.ctx, store, troop); !reflect.DeepEqual(initial, denied) {
		t.Fatal("denied navigation request changed the troop")
	}
	if err := game.MarchTo(c.ctx, alliance, request); err != nil {
		t.Fatal(err)
	}
	route, err := game.Troop(c.ctx, alliance, troop)
	if err != nil || route.Status != slg.Marching || route.StoredPosition != start || len(route.Waypoints) < 3 ||
		route.Waypoints[0].Position != start || !route.Waypoints[0].At.Equal(departure) ||
		route.Waypoints[len(route.Waypoints)-1].Position != goal {
		t.Fatalf("Profile did not persist a detour from source to goal: %+v, %v", route, err)
	}
	planned := failoverRecord(t, c.ctx, store, troop)
	if planned.Authority != initial.Authority || planned.Fencing != initial.Fencing ||
		planned.State.Position != start || len(planned.Timers) != len(route.Waypoints)-1 {
		t.Fatalf("detour did not persist independent waypoint deadlines: %+v", planned)
	}
	cross := -1
	for i, current := range route.Waypoints[1:] {
		previous := route.Waypoints[i]
		timer := planned.Timers[i]
		if !current.At.After(previous.At) || obstacles.Blocks(previous.Position, current.Position) ||
			!timer.At.Equal(current.At) || timer.Command.Vector != current.Position || timer.Group == "" {
			t.Fatalf("invalid stored segment or deadline: %+v → %+v, timer %+v", previous, current, timer)
		}
		if previous.Position.X < 0 && current.Position.X >= 0 {
			if cross != -1 {
				t.Fatal("routed march crossed the boundary more than once")
			}
			cross = i
		}
	}
	if cross < 0 {
		t.Fatal("detour has no scheduled east handoff")
	}
	from, to := route.Waypoints[cross], route.Waypoints[cross+1]
	fraction := -from.Position.X / (to.Position.X - from.Position.X)
	atWall := from.At.Add(time.Duration(float64(to.At.Sub(from.At)) * fraction))
	cameraConfig := config
	cameraConfig.Now = func() time.Time { return atWall }
	cameras, err := slg.New(runtime, cameraConfig)
	if err != nil {
		t.Fatal(err)
	}
	camera := slg.Camera{Bounds: c.config.Bounds}
	var observed foundation.Vec2
	waitFor(t, c.ctx, "authorized camera observes the interpolated wall bypass", func(ctx context.Context) error {
		scene, err := cameras.Camera(ctx, alliance, camera)
		if err != nil {
			return err
		}
		if len(scene.Entities) != 1 || scene.Entities[0].ID != troop ||
			string(scene.Entities[0].Components[slg.StatusKey]) != string(slg.Marching) ||
			scene.Entities[0].Components[slg.RouteKey] != nil {
			return fmt.Errorf("authorized camera did not project the active route once: %+v", scene)
		}
		observed = scene.Entities[0].Position
		if math.Abs(observed.X) > 1e-6 || (wall.Min.Y <= observed.Y && observed.Y <= wall.Max.Y) {
			return fmt.Errorf("camera placed the troop on or through the wall: %v", observed)
		}
		denied, err := cameras.Camera(ctx, "rival", camera)
		if err != nil || len(denied.Entities) != 0 {
			return fmt.Errorf("unauthorized camera received the allied detour: %+v, %v", denied, err)
		}
		return nil
	})

	// The waypoint timers run against the actual Worker clocks. The
	// deterministic Profile clock above is only for planning and the camera.
	liveConfig := config
	liveConfig.Now = time.Now
	finalProfile, err := slg.New(runtime, liveConfig)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "real deadlines finish the routed march", func(ctx context.Context) error {
		row, err := finalProfile.Troop(ctx, alliance, troop)
		if err != nil {
			return err
		}
		if row.Status != slg.Arrived || row.StoredPosition != goal || row.Position != goal || row.Version != route.Version ||
			!row.ArrivalAt.Equal(route.Waypoints[len(route.Waypoints)-1].At) || row.Units != 12 {
			return fmt.Errorf("routed march not settled at its final waypoint: %+v", row)
		}
		return nil
	})
	settled := failoverRecord(t, c.ctx, store, troop)
	requireAuthority(t, settled.Authority, troop, "east", initial.Authority.Epoch+1)
	move := settled.Migration
	if settled.Authority.Cell != "east" || settled.Fencing == "" || settled.Fencing == initial.Fencing ||
		move == nil || (move.Stage != authority.Committed && move.Stage != authority.Forwarding) ||
		move.Destination.Position != route.Waypoints[cross+1].Position || move.TargetFencing != settled.Fencing ||
		settled.State.ViewVersion != planned.State.ViewVersion+foundation.Version(len(planned.Timers)) || len(settled.Timers) != 0 {
		t.Fatalf("expected one fenced cross-Cell waypoint and one version advance per deadline: %+v", settled)
	}
	requireGeometryStaleWriter(t, c, c.west, planned, "retired-routed-march-source")
	waitFor(t, c.ctx, "western ingress sees the final east projection once", func(ctx context.Context) error {
		scene, err := finalProfile.Camera(ctx, alliance, camera)
		if err != nil {
			return err
		}
		if len(scene.Entities) != 1 || scene.Entities[0].ID != troop || scene.Entities[0].Position != goal ||
			scene.Entities[0].Version != settled.State.ViewVersion || string(scene.Entities[0].Components[slg.StatusKey]) != string(slg.Arrived) {
			return fmt.Errorf("final camera not converged to the east authority: %+v", scene)
		}
		return nil
	})
	restarted, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.MarchTo(c.ctx, alliance, request); err != nil {
		t.Fatal(err)
	}
	different := request
	different.Destination.X++
	if err := restarted.MarchTo(c.ctx, alliance, different); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("conflicting destination reused the same routed command ID: %v", err)
	}
	if after := failoverRecord(t, c.ctx, store, troop); !reflect.DeepEqual(settled, after) {
		t.Fatalf("routed march replay rewrote settled authority: %+v", after)
	}
	verifyDetourDeadlines(t, c.ctx, store, planned, cross, settled)
	t.Logf("camera saw wall bypass at %v; %d committed waypoint receipts, one east handoff, arrival and replay verified",
		observed, len(planned.Timers))
}

func verifyDetourDeadlines(t *testing.T, ctx context.Context, store *authority.Store, planned authority.Record,
	cross int, settled authority.Record,
) {
	t.Helper()
	count := 0
	_, err := store.ReplayJournal(ctx, planned.Revision, func(entry authority.JournalEntry) error {
		if entry.Entity != settled.Authority.Entity {
			return nil
		}
		if count >= len(planned.Timers) {
			return fmt.Errorf("extra committed waypoint: %+v", entry)
		}
		timer := planned.Timers[count]
		owner := planned.Authority
		if count >= cross {
			owner = settled.Authority
		}
		if entry.ID != "fire-plan:"+timer.Group+":"+timer.ID || entry.Outcome != authority.Applied ||
			entry.Owner != owner.Node || entry.Epoch != owner.Epoch ||
			entry.ViewVersion != planned.State.ViewVersion+foundation.Version(count+1) ||
			!reflect.DeepEqual(entry.Effect, &timer.Command) {
			return fmt.Errorf("wrong waypoint order, effect or authority: %+v", entry)
		}
		count++
		return nil
	})
	if err != nil || count != len(planned.Timers) {
		t.Fatalf("expected one confirmed receipt per waypoint, got %d: %v", count, err)
	}
}
