package mmo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/mmo"
)

func TestPlayerObserverCentersKeepsOnlyBoundedCompletedProjections(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	kernel, err := world.New(world.Config{ID: "observer-centers", Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "local", Bounds: cfg.Bounds, ChunkSize: 4, IndexSize: 2, TickInterval: cfg.TickInterval, EventLimit: 16,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	runtime, err := profile.NewLocal(space, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	game := createGame(t, runtime, cfg)
	center := foundation.Vec2{X: -2, Y: 3}
	player := join(t, game, "viewer", center)
	check := func(open, sampled int) {
		t.Helper()
		report, err := game.PlayerObserverCenters(ctx)
		if err != nil || report.Open != uint64(open) || len(report.Centers) != sampled {
			t.Fatalf("want %d open and %d sampled projection(s), got %+v (%v)", open, sampled, report, err)
		}
		for _, sample := range report.Centers {
			if sample.Position != center || sample.At.IsZero() {
				t.Fatalf("invalid Runtime center: %+v", sample)
			}
		}
	}
	check(0, 0)
	var observations []*mmo.PlayerObservation
	for i := 0; i <= profile.MaxPlayerObserverCenters; i++ {
		observation, err := game.OpenPlayerObservation(ctx, player, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(observation.Close)
		observations = append(observations, observation)
	}
	check(profile.MaxPlayerObserverCenters+1, 0)
	for _, observation := range observations {
		if _, err := observation.Capture(ctx); err != nil {
			t.Fatal(err)
		}
	}
	check(profile.MaxPlayerObserverCenters+1, profile.MaxPlayerObserverCenters)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := game.PlayerObserverCenters(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	observations[0].Close()
	observations[0].Close()
	check(profile.MaxPlayerObserverCenters, profile.MaxPlayerObserverCenters-1)
	if err := game.Leave(ctx, player); err != nil {
		t.Fatal(err)
	}
	check(profile.MaxPlayerObserverCenters, 0)
	for _, observation := range observations {
		observation.Close()
	}
	check(0, 0)
}
