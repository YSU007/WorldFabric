package standard

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/profiles/slg"
)

func build(ctx, root context.Context, def Definition, setup projectSetup) (*run, error) {
	const cadence = 50 * time.Millisecond
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: -64, Y: -40}, Max: foundation.Vec2{X: 64, Y: 40},
	}
	var origin foundation.Vec2
	if def.ID == largeCoordinateScenario {
		bounds = foundation.Bounds{
			Min: foundation.Vec2{X: 1e12, Y: -2e12},
			Max: foundation.Vec2{X: 1e12 + 1e6, Y: -2e12 + 1e6},
		}
		origin = foundation.Vec2{X: bounds.Min.X + 500_000, Y: bounds.Min.Y + 500_000}
	}
	tileDepth := setup.Configuration.TileDepth
	if tileDepth == 0 && (def.Profile == "slg" || def.ID == "mmo-seamless" || def.ID == largeCoordinateScenario) {
		tileDepth = 4
	}
	config := world.SpaceConfig{
		ID: "overworld", Bounds: bounds, ChunkSize: 8, IndexSize: 4, GhostMargin: 8,
		TickInterval: cadence, EventLimit: 128, DebugObserverLimit: 8, SpatialTileDepth: tileDepth,
		SpatialTileTiming: tileDepth > 0,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{X: origin.X, Y: bounds.Max.Y}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{X: origin.X, Y: bounds.Min.Y}, Max: bounds.Max}},
		},
	}
	profileName, profileVersion := def.Profile, mmo.ProfileVersion
	if tileDepth > 0 {
		if profileName == "mmo" {
			config.SpatialTileKinds = []string{"npc", "player"}
			config.SpatialTileMovers = true
		} else {
			config.SpatialTileKinds = []string{"city", "troop"}
			config.SpatialTilePlanMovers = true
		}
	}
	if profileName == "slg" {
		profileVersion = slg.ProfileVersion
		config.Mode = simulation.EventDriven
		if def.ID == "slg-sticky" {
			config.OwnershipPolicy = world.StickyOwnership{}
		}
	}
	kernel, err := world.New(world.Config{ID: foundation.WorldID(def.ID), CaptureLifecycle: true, Spaces: []world.SpaceConfig{config}})
	if err != nil {
		return nil, err
	}
	space, _ := kernel.Space(config.ID)
	start := time.Now()
	runtime, err := profile.NewLocal(space, start)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(root)
	result := &run{State: State{Definition: def}, space: space}
	step := func(ctx context.Context) error { return space.Run(ctx, nil) }
	if profileName == "mmo" {
		err = configureMMO(ctx, runtime, result, bounds, origin, cadence, setup)
		if err == nil {
			result.playerAOI, err = result.mmo.OpenPlayerObservation(ctx, result.Actor, space.LifecycleJournal())
		}
		if err == nil {
			result.PlayerPerspective = "mmo-aoi"
			step = result.mmo.Run
		}
	} else {
		err = configureSLG(ctx, runtime, result, bounds, setup)
		if err == nil {
			result.slgCamera, err = result.slg.NewTroopCameraObserver(slgActor, result.Actor, 16, space.LifecycleJournal())
			result.PlayerPerspective = "slg-fog"
		}
		if err == nil {
			result.timers = &timerEvents{queue: make(chan timerResult, timerHistoryLimit)}
			step = func(ctx context.Context) error { return space.Run(ctx, result.timers.collect) }
		}
	}
	if err != nil {
		cancel()
		return nil, err
	}
	options := local.ProfileOptions{Name: profileName, Version: profileVersion}
	if result.mmo != nil {
		options.PlayerObserver = local.PlayerObserverBinding{Space: space.ID(), Inspection: result.mmo, Sample: result.playerAOI, RetainConfigurationTraces: true}
	}
	backend, err := local.NewWithDebugObserverControl(runCtx, kernel, options)
	if err != nil {
		cancel()
		return nil, err
	}
	result.Backend, result.InstanceID = backend, backend.InstanceID()
	result.cancel, result.done = cancel, make(chan struct{})
	go func() {
		defer close(result.done)
		if err := step(runCtx); err != nil && !errors.Is(err, runCtx.Err()) {
			slog.Error("studio scenario runtime stopped", "instance", result.InstanceID, "error", err)
		}
	}()
	return result, nil
}

func configureMMO(ctx context.Context, runtime *profile.Local, r *run, bounds foundation.Bounds, origin foundation.Vec2, cadence time.Duration, setup projectSetup) error {
	config := mmo.DefaultConfig()
	config.Bounds, config.TickInterval = bounds, cadence
	config.NPCSpeed = 0
	config.AOIRadius, config.AOIMaxEntities = 16, 64
	// Keep all project defaults within the Sandbox management ceiling.
	config.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 32 + config.AOIHysteresis, MaxEntities: 64}
	if setup.Configuration.MMORadius != nil {
		config.AOIRadius = *setup.Configuration.MMORadius
	}
	game, err := mmo.New(runtime, config)
	if err != nil {
		return err
	}
	r.mmo = game
	worldPosition := func(position foundation.Vec2) foundation.Vec2 {
		return foundation.Vec2{X: origin.X + position.X, Y: origin.Y + position.Y}
	}
	r.Actor, err = game.Join(ctx, profile.JoinRequest{Name: "Scout", Position: worldPosition(setup.actorPosition(foundation.Vec2{X: -8}))})
	if err != nil {
		return err
	}
	r.Target, err = game.AddNPC(ctx, "Border guard", worldPosition(foundation.Vec2{X: -5, Y: 1}))
	if err != nil {
		return err
	}
	for _, npc := range []struct {
		name string
		pos  foundation.Vec2
	}{
		{"West sentry", foundation.Vec2{X: -24, Y: 2}},
		{"Crossing patrol", foundation.Vec2{X: 6, Y: -6}},
		{"East sentry", foundation.Vec2{X: 18, Y: 5}},
		{"Watch post", foundation.Vec2{X: 31, Y: -10}},
	} {
		if _, err := game.AddNPC(ctx, npc.name, worldPosition(npc.pos)); err != nil {
			return err
		}
	}
	r.Commands = []string{"move", "strike", "keyboard-enter", "keyboard-move", "keyboard-leave"}
	return nil
}

func configureSLG(ctx context.Context, runtime *profile.Local, r *run, bounds foundation.Bounds, setup projectSetup) error {
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = bounds, 8
	navigator, err := movement.NewNavigator(bounds, []foundation.Bounds{{
		Min: foundation.Vec2{X: -2, Y: -3}, Max: foundation.Vec2{X: 2, Y: 4},
	}}, 1)
	if err != nil {
		return err
	}
	config.Navigation = navigator
	game, err := slg.New(runtime, config)
	if err != nil {
		return err
	}
	r.slg = game
	r.Actor, err = game.AddTroop(ctx, slgActor, "Scouts", setup.actorPosition(foundation.Vec2{X: -10}), 40)
	if err != nil {
		return err
	}
	if _, err := game.AddCity(ctx, slgActor, "Harbor", foundation.Vec2{X: -22, Y: -8}); err != nil {
		return err
	}
	if _, err := game.AddCity(ctx, "east-team", "Outpost", foundation.Vec2{X: 23, Y: 8}); err != nil {
		return err
	}
	if _, err := game.AddResource(ctx, "Iron", foundation.Vec2{X: 9, Y: -12}, 300); err != nil {
		return err
	}
	r.Commands = []string{"march", "redirect", "pause", "resume", "speed"}
	return nil
}
