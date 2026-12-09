package mmo_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
)

func TestPlayerObservationPublishesTheActualMembershipRevision(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	cfg.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 10, MaxEntities: 4}
	kernel, err := world.New(world.Config{ID: "observer-projection", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "local", Bounds: cfg.Bounds, ChunkSize: 4, IndexSize: 2, TickInterval: cfg.TickInterval, EventLimit: 16,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	local, err := profile.NewLocal(space, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	game := createGame(t, local, cfg)
	player := join(t, game, "viewer", foundation.Vec2{X: -2})
	guard := addNPC(t, game, "guard", foundation.Vec2{X: 1})
	observation, err := game.OpenPlayerObservation(ctx, player, space.LifecycleJournal())
	if err != nil {
		t.Fatal(err)
	}
	defer observation.Close()

	initial, err := observation.Capture(ctx)
	if err != nil || initial.Configuration.Revision != 1 || initial.Sequence != 1 ||
		!slices.Equal(initial.Entered, []foundation.EntityID{player, guard}) {
		t.Fatalf("initial observation: %+v (%v)", initial, err)
	}
	_, err = game.ConfigurePlayerObserver(ctx, player, 1, profile.PlayerAOIOverride{Radius: pointer(2.0)})
	if err != nil {
		t.Fatal(err)
	}
	retained, err := observation.Capture(ctx)
	if err != nil || retained.Configuration.Revision != 2 || retained.Sequence != 2 || len(retained.Left) != 0 ||
		!slices.Equal(visibleIDs(retained.Visible), []foundation.EntityID{player, guard}) {
		t.Fatalf("hysteresis membership: %+v (%v)", retained, err)
	}
	_, err = game.ConfigurePlayerObserver(ctx, player, 2, profile.PlayerAOIOverride{Radius: pointer(2.0), Hysteresis: pointer(0.0)})
	if err != nil {
		t.Fatal(err)
	}
	contracted, err := observation.Capture(ctx)
	if err != nil || contracted.Configuration.Revision != 3 || !slices.Equal(contracted.Left, []foundation.EntityID{guard}) {
		t.Fatalf("contracted membership: %+v (%v)", contracted, err)
	}
	_, err = game.ConfigurePlayerObserver(ctx, player, 3, profile.PlayerAOIOverride{})
	if err != nil {
		t.Fatal(err)
	}
	expanded, err := observation.Capture(ctx)
	if err != nil || expanded.Configuration.Revision != 4 || !slices.Equal(expanded.Entered, []foundation.EntityID{guard}) {
		t.Fatalf("expanded membership: %+v (%v)", expanded, err)
	}
	resynced, err := observation.Resync(ctx)
	if err != nil || !resynced.Reset || resynced.Configuration.Revision != 4 ||
		!slices.Equal(resynced.Entered, []foundation.EntityID{player, guard}) {
		t.Fatalf("resync did not replace the baseline: %+v (%v)", resynced, err)
	}
	observation.Close()
	if _, err := observation.Capture(ctx); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("closed observation: %v", err)
	}
	history := space.ReadLifecycleEvents(runtimeevents.Cursor{}, 32, runtimeevents.Filter{PlayerObserver: player})
	type projection struct {
		kind     string
		entity   foundation.EntityID
		revision uint64
		sequence uint64
	}
	var actual []projection
	var reference string
	for _, event := range history.Events {
		if event.ObserverRef == "" {
			continue
		}
		if reference == "" {
			reference = event.ObserverRef
		}
		if event.ObserverRef != reference || !event.PlayerObserver || event.ObserverEntity != player {
			t.Fatalf("incorrect Runtime observer identity: %+v", event)
		}
		actual = append(actual, projection{event.Type, event.Entity, event.ObservationRevision, event.ObserverSequence})
	}
	want := []projection{
		{runtimeevents.ObserverCreated, player, 1, 1},
		{runtimeevents.AOIEntered, player, 1, 1}, {runtimeevents.AOIEntered, guard, 1, 1},
		{runtimeevents.AOILeft, guard, 3, 3}, {runtimeevents.AOIEntered, guard, 4, 4},
		{runtimeevents.ObserverResynced, player, 4, 5}, {runtimeevents.ObserverClosed, player, 4, 5},
	}
	if !slices.Equal(actual, want) || len(history.Events) != len(want)+3 {
		t.Fatalf("Runtime history = %+v, want %+v with three actual configuration transitions", actual, want)
	}

	bursty, err := game.OpenPlayerObservation(ctx, player, space.LifecycleJournal())
	if err != nil {
		t.Fatal(err)
	}
	defer bursty.Close()
	last, err := bursty.Capture(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < runtimeevents.Capacity; i++ {
		var override profile.PlayerAOIOverride
		if i%2 == 0 {
			override = profile.PlayerAOIOverride{Radius: pointer(2.0), Hysteresis: pointer(0.0)}
		}
		set, err := game.ConfigurePlayerObserver(ctx, player, last.Configuration.Revision, override)
		if err != nil {
			t.Fatal(err)
		}
		last, err = bursty.Capture(ctx)
		if err != nil || last.Configuration.Revision != set.Revision || len(last.Entered)+len(last.Left) != 1 {
			t.Fatalf("actual membership at iteration %d: %+v (%v)", i, last, err)
		}
	}
	gap := space.ReadLifecycleEvents(history.Next, 16, runtimeevents.Filter{PlayerObserver: player})
	if !gap.Expired || len(gap.Events) > 16 || gap.Overwritten == 0 {
		t.Fatalf("slow reader did not see the bounded native source gap: %+v", gap)
	}
	baseline, err := bursty.Resync(ctx)
	if err != nil || baseline.Configuration.Revision != last.Configuration.Revision ||
		!slices.Equal(visibleIDs(baseline.Visible), visibleIDs(last.Visible)) {
		t.Fatalf("observation baseline after a capture gap: %+v (%v)", baseline, err)
	}
}
