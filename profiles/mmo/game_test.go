package mmo_test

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
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/mmo"
)

var worldBounds = foundation.Bounds{
	Min: foundation.Vec2{X: -20, Y: -20}, Max: foundation.Vec2{X: 20, Y: 20},
}

func localWorld(t *testing.T, tick time.Duration, options ...profile.LocalOption) (*world.Space, *profile.Local) {
	t.Helper()
	west, east := worldBounds, worldBounds
	west.Max.X, east.Min.X = 0, 0
	w, err := world.New(world.Config{ID: "mmo", Spaces: []world.SpaceConfig{{
		ID: "world", Bounds: worldBounds, ChunkSize: 4, IndexSize: 2, GhostMargin: 4,
		Cells:        []partition.Cell{{ID: "west", Bounds: west}, {ID: "east", Bounds: east}},
		TickInterval: tick, EventLimit: 16,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := w.Space("world")
	local, err := profile.NewLocal(space, time.Unix(2000, 0), options...)
	if err != nil {
		t.Fatal(err)
	}
	return space, local
}

func mmoConfig() mmo.Config {
	cfg := mmo.DefaultConfig()
	cfg.Bounds = worldBounds
	cfg.TickInterval = time.Second
	cfg.AOIRadius, cfg.AOIHysteresis = 5, 2
	cfg.MaxSpeed, cfg.NPCSpeed, cfg.NPCRadius = 6, 1, 3
	cfg.AttackRange = 3
	return cfg
}

func createGame(t *testing.T, runtime profile.Runtime, cfg mmo.Config) *mmo.Game {
	t.Helper()
	g, err := mmo.New(runtime, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func join(t *testing.T, game *mmo.Game, name string, pos foundation.Vec2) foundation.EntityID {
	t.Helper()
	id, err := game.Join(context.Background(), profile.JoinRequest{Name: name, Position: pos})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func addNPC(t *testing.T, game *mmo.Game, name string, pos foundation.Vec2) foundation.EntityID {
	t.Helper()
	id, err := game.AddNPC(context.Background(), name, pos)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestMMOActorContinuityAcrossCells(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	space, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	player := join(t, game, "traveler", foundation.Vec2{X: -1})
	npc := addNPC(t, game, "guard", foundation.Vec2{X: 1})

	initial, ok := space.Owner(player)
	if !ok || initial.Cell != "west" {
		t.Fatalf("initial authority = %+v, %v", initial, ok)
	}
	if err := game.Strike(ctx, player, profile.StrikeRequest{ID: "cross-cell", Target: npc}); err != nil {
		t.Fatalf("cross-cell strike: %v", err)
	}
	if got := readComponent(t, local, npc, mmo.HealthKey); got != "90" {
		t.Fatalf("health after cross-cell strike = %s", got)
	}
	before := visibilitySet(t, game, player, nil)
	if len(before) != 2 {
		t.Fatalf("entities in initial observer region = %v", before)
	}
	if err := game.Input(ctx, player, profile.InputRequest{ID: "go-east", Velocity: foundation.Vec2{X: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := game.Step(ctx); err != nil {
		t.Fatal(err)
	}
	after, ok := space.Owner(player)
	if !ok || after.Cell != "east" || after.Epoch != initial.Epoch+1 {
		t.Fatalf("player after crossing = %+v, %v", after, ok)
	}
	playerView, err := local.View(ctx, player)
	if err != nil || playerView.ID != player || playerView.Position.X != 1 {
		t.Fatalf("player moved to %+v, %v", playerView, err)
	}
	if !reflect.DeepEqual(visibilitySet(t, game, player, before), before) {
		t.Fatal("crossing changed still-visible entity identity")
	}
	if err := game.Input(ctx, player, profile.InputRequest{ID: "go-west", Velocity: foundation.Vec2{X: -2}}); err != nil {
		t.Fatal(err)
	}
	if err := game.Step(ctx); err != nil {
		t.Fatal(err)
	}
	returned, _ := space.Owner(player)
	if returned.Cell != "west" || returned.Epoch != after.Epoch+1 {
		t.Fatalf("session input after crossing failed: %+v", returned)
	}
	if err := game.Leave(ctx, player); err != nil {
		t.Fatal(err)
	}
	if _, err := game.Observe(ctx, player, before); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("closed player session can still observe: %v", err)
	}
}

func TestMMOVisibilityAndExitHysteresis(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.NPCSpeed = 0
	cfg.Visibility = func(_, target entity.View) bool { return string(target.Components[mmo.NameKey]) != "hidden" }
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	player := join(t, game, "observer", foundation.Vec2{})
	tracked := addNPC(t, game, "tracked", foundation.Vec2{X: 4})
	unseen := addNPC(t, game, "outside-enter", foundation.Vec2{X: 6})
	hidden := addNPC(t, game, "hidden", foundation.Vec2{X: 1})
	if err := local.Apply(ctx, "secret", entity.Command{Target: tracked, Kind: entity.SetComponent, Key: "loot-seed",
		Component: entity.Component{Data: []byte("only server sees this")}}); err != nil {
		t.Fatal(err)
	}
	views, err := game.Observe(ctx, player, nil)
	if err != nil {
		t.Fatal(err)
	}
	initial := make(map[foundation.EntityID]struct{})
	for _, view := range views {
		if _, leaked := view.Components["loot-seed"]; leaked {
			t.Fatal("private component leaked through the profile")
		}
		initial[view.ID] = struct{}{}
	}
	if _, seen := initial[tracked]; !seen || len(initial) != 2 {
		t.Fatalf("in-range policy result = %v, excluded entity IDs: %d, %d", initial, unseen, hidden)
	}
	move := func(id string, target foundation.EntityID, x float64) {
		t.Helper()
		if err := local.Apply(ctx, id, entity.Command{Target: target, Kind: entity.Move, Vector: foundation.Vec2{X: x}}); err != nil {
			t.Fatal(err)
		}
	}
	move("into-exit-band", tracked, 6)
	outer := visibilitySet(t, game, player, initial)
	if _, seen := outer[tracked]; !seen || len(outer) != 2 {
		t.Fatalf("hysteresis membership = %v", outer)
	}
	move("past-exit", tracked, 8)
	if outer := visibilitySet(t, game, player, outer); len(outer) != 1 {
		t.Fatalf("exited target remains visible: %v", outer)
	}
	move("return-but-hide", tracked, 1)
	if err := local.Apply(ctx, "change-visibility", entity.Command{Target: tracked, Kind: entity.SetComponent, Key: mmo.NameKey,
		Component: entity.Component{Public: true, Data: []byte("hidden")}}); err != nil {
		t.Fatal(err)
	}
	if result := visibilitySet(t, game, player, initial); len(result) != 1 {
		t.Fatalf("previous visibility overrode current authorization: %v", result)
	}
	if err := game.Strike(ctx, player, profile.StrikeRequest{ID: "hidden", Target: hidden}); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("hidden target could be struck: %v", err)
	}
	if err := game.Strike(ctx, player, profile.StrikeRequest{ID: "too-far", Target: unseen}); !errors.Is(err, mmo.ErrOutOfReach) {
		t.Fatalf("target outside range could be struck: %v", err)
	}
}

func visibilitySet(t *testing.T, game *mmo.Game, actor foundation.EntityID,
	previous map[foundation.EntityID]struct{},
) map[foundation.EntityID]struct{} {
	t.Helper()
	views, err := game.Observe(context.Background(), actor, previous)
	if err != nil {
		t.Fatal(err)
	}
	active := make(map[foundation.EntityID]struct{}, len(views))
	for _, view := range views {
		if _, duplicate := active[view.ID]; duplicate {
			t.Fatalf("duplicated visible entity %d", view.ID)
		}
		active[view.ID] = struct{}{}
	}
	return active
}

func readComponent(t *testing.T, runtime profile.Runtime, id foundation.EntityID, key string) string {
	t.Helper()
	view, err := runtime.View(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return string(view.Components[key])
}
