package distributed_test

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickySLGMarchAndRetainedCamera(t *testing.T) {
	t.Run("flat", func(t *testing.T) { testNativeStickySLGMarchAndRetainedCamera(t, false) })
	t.Run("paged", func(t *testing.T) { testNativeStickySLGMarchAndRetainedCamera(t, true) })
}

func testNativeStickySLGMarchAndRetainedCamera(t *testing.T, paged bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
		config.EventTimerWorkCache = true
		config.EventSettledWorkCache = true
		config.EventDeadlineWorkIndex = true
		config.EventDeadlinePagedProjection = paged
		config.EventAnchoredPlans = true
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	runtime, err := profilemesh.New(c.config, []string{c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize, config.CameraChunkCoverage = c.config.Bounds, c.config.ChunkSize, true
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	const owner = "north"
	troop, err := game.AddTroop(c.ctx, owner, "Scouts", foundation.Vec2{X: -4}, 25)
	if err != nil {
		t.Fatal(err)
	}
	setup := slgRecord(t, c.ctx, store, troop)
	if setup.Authority.Node != "west" || setup.Authority.Cell != "west" {
		t.Fatalf("unexpected initial authority: %+v", setup.Authority)
	}
	destination := foundation.Vec2{X: 12, Y: 1}
	resource, err := game.AddResource(c.ctx, "landmark", destination, 1)
	if err != nil {
		t.Fatal(err)
	}
	request := slg.MarchRequest{
		ID: "sticky-crossing-plan", Troop: troop, Speed: 8, Waypoints: []foundation.Vec2{destination},
	}
	if err := game.March(c.ctx, owner, request); err != nil {
		t.Fatal(err)
	}
	planned := slgRecord(t, c.ctx, store, troop)
	if planned.Authority != setup.Authority || len(planned.Timers) != 1 {
		t.Fatalf("crossing plan lacked one durable timer: %+v", planned)
	}
	key, err := planned.Timers[0].FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "V5 arrival settles across geometry without changing the authority", func(ctx context.Context) error {
		record, placement, err := store.GetActivePlacement(ctx, troop)
		if err != nil {
			return err
		}
		if record.Authority != setup.Authority || record.Fencing != setup.Fencing || record.Migration != nil {
			t.Fatalf("march moved authority: %+v", record)
		}
		if record.State.Position != destination || placement.Cell != "east" || len(record.Timers) != 0 {
			return fmt.Errorf("arrival pending at %+v with %d timers", record.State.Position, len(record.Timers))
		}
		found, err := store.LookupReceipt(ctx, troop, key)
		if err != nil {
			return err
		}
		if !found || record.State.Version != planned.State.Version+1 || record.State.ViewVersion != planned.State.ViewVersion+1 {
			t.Fatalf("arrival did not atomically apply once with a receipt: %+v", record)
		}
		return nil
	})

	observer := &profile.Observer{ID: strings.Repeat("d", 32)}
	chunk, err := foundation.LocateGrid(destination, c.config.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	cameras := []slg.CameraRequest{
		{Actor: owner, Camera: slg.Camera{Bounds: cameraDot(destination.X, destination.Y)}},
		{Actor: "rival", Camera: slg.Camera{Bounds: cameraDot(destination.X, destination.Y)}},
		{Actor: owner, Camera: slg.Camera{Chunks: []foundation.GridCoord{chunk}, Zoom: 2}},
	}
	waitFor(t, c.ctx, "east cameras see only authorized sticky state and the correct chunk totals", func(ctx context.Context) error {
		observer.Serial++
		frame, err := game.CaptureCamerasObserved(ctx, observer, cameras)
		if err != nil {
			return err
		}
		scenes := make([]slg.Scene, len(cameras))
		for i := range cameras {
			scenes[i], err = frame.Scene(ctx, i)
			if err != nil {
				return err
			}
		}
		if len(scenes[0].Entities) != 2 || len(scenes[1].Entities) != 1 || scenes[1].Entities[0].ID != resource ||
			!reflect.DeepEqual(scenes[2].Chunks, []slg.ChunkSummary{{Coord: chunk, Resources: 1, Troops: 1}}) {
			return fmt.Errorf("unexpected sticky camera scenes: %+v", scenes)
		}
		for _, view := range scenes[0].Entities {
			if view.ID == troop && view.Position == destination {
				if view.Components[slg.RouteKey] != nil || view.Components[slg.OwnerKey] != nil {
					t.Fatalf("camera exposed internal troop components: %+v", view)
				}
				return nil
			}
		}
		return fmt.Errorf("remote sticky troop unavailable at destination: %+v", scenes[0])
	})

	request.ID, request.Waypoints, request.Speed = "sticky-routed-plan", []foundation.Vec2{{X: 20, Y: 1}}, 1
	if err := game.March(c.ctx, owner, request); err != nil {
		t.Fatal(err)
	}
	final, err := store.GetActive(c.ctx, troop)
	if err != nil || final.Authority != setup.Authority || len(final.Timers) != 1 {
		t.Fatalf("second plan did not route from geometric east to canonical west: %+v, %v", final, err)
	}
	if state, err := game.Troop(c.ctx, owner, troop); err != nil || state.Status != slg.Marching {
		t.Fatalf("second plan could not read remote current authority: %+v, %v", state, err)
	}
}
