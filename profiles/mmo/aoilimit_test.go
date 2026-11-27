package mmo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

type queryOrder struct {
	profile.Runtime
	reverse bool
}

func (r *queryOrder) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	views, err := r.Runtime.Query(ctx, region)
	if r.reverse {
		slices.Reverse(views)
	}
	return views, err
}

func TestMMOAOIMaxEntitiesPicksNearestAuthorized(t *testing.T) {
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 3
	cfg.Visibility = func(_, target entity.View) bool { return string(target.Components[mmo.NameKey]) != "hidden" }
	_, local := localWorld(t, cfg.TickInterval)
	runtime := &queryOrder{Runtime: local, reverse: true}
	game := createGame(t, runtime, cfg)
	addNPC(t, game, "far-first", foundation.Vec2{X: 4})
	firstTie := addNPC(t, game, "first-tie", foundation.Vec2{X: -2})
	addNPC(t, game, "second-tie", foundation.Vec2{X: 2})
	coincident := addNPC(t, game, "coincident", foundation.Vec2{})
	addNPC(t, game, "hidden", foundation.Vec2{X: 0.5})
	actor := join(t, game, "observer", foundation.Vec2{})
	want := []foundation.EntityID{firstTie, coincident, actor}

	for _, reverse := range []bool{true, false} {
		runtime.reverse = reverse
		assertObservation(t, game, actor, nil, want)
	}
}

func TestMMOAOIMaxEntitiesReservesAuthorizedObserver(t *testing.T) {
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 1
	allowObserver := true
	cfg.Visibility = func(observer, target entity.View) bool { return target.ID != observer.ID || allowObserver }
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	other := addNPC(t, game, "coincident", foundation.Vec2{})
	actor := join(t, game, "observer", foundation.Vec2{})
	assertObservation(t, game, actor, nil, []foundation.EntityID{actor})

	allowObserver = false
	assertObservation(t, game, actor, map[foundation.EntityID]struct{}{actor: {}}, []foundation.EntityID{other})
}

func TestMMOAOIMaxEntitiesRespectsHysteresis(t *testing.T) {
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 2
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	actor := join(t, game, "observer", foundation.Vec2{})
	tracked := addNPC(t, game, "tracked", foundation.Vec2{X: 4})
	unseen := addNPC(t, game, "unseen", foundation.Vec2{X: 5.5})
	assertObservation(t, game, actor, nil, []foundation.EntityID{actor, tracked})
	if err := local.Apply(context.Background(), "move-tracked", entity.Command{
		Target: tracked, Kind: entity.Move, Vector: foundation.Vec2{X: 6},
	}); err != nil {
		t.Fatal(err)
	}
	assertObservation(t, game, actor, map[foundation.EntityID]struct{}{actor: {}, tracked: {}}, []foundation.EntityID{actor, tracked})
	assertObservation(t, game, actor, map[foundation.EntityID]struct{}{actor: {}, tracked: {}, unseen: {}}, []foundation.EntityID{actor, unseen})
	assertObservation(t, game, actor, nil, []foundation.EntityID{actor})
}

func TestMMOAOIMaxEntitiesRejectsNegative(t *testing.T) {
	cfg := mmoConfig()
	cfg.AOIMaxEntities = -1
	_, local := localWorld(t, cfg.TickInterval)
	if _, err := mmo.New(local, cfg); !errors.Is(err, mmo.ErrConfig) {
		t.Fatalf("negative AOI limit error = %v", err)
	}
}

func assertObservation(t *testing.T, game *mmo.Game, actor foundation.EntityID,
	previous map[foundation.EntityID]struct{}, want []foundation.EntityID,
) {
	t.Helper()
	views, err := game.Observe(context.Background(), actor, previous)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]foundation.EntityID, len(views))
	for i, view := range views {
		ids[i] = view.ID
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("visible IDs = %v, want %v", ids, want)
	}
}
