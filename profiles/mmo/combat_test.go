package mmo_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

type hookRuntime struct {
	profile.Runtime
	apply func(context.Context, string, entity.Command) error
}

func (r hookRuntime) Apply(ctx context.Context, id string, command entity.Command) error {
	return r.apply(ctx, id, command)
}

func TestStrikeRetriesSameCommandAfterLostReply(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	lostReply := errors.New("strike committed but reply lost")
	var exactID string
	var exactCommand entity.Command
	calls := 0
	game := createGame(t, hookRuntime{
		Runtime: local,
		apply: func(ctx context.Context, id string, command entity.Command) error {
			if command.Kind != entity.SetComponent || command.Key != mmo.HealthKey || command.ExpectedViewVersion == 0 {
				t.Fatalf("strike did not carry target view CAS: %+v", command)
			}
			calls++
			if calls == 1 {
				exactID, exactCommand = id, command
				if err := local.Apply(ctx, id, command); err != nil {
					t.Fatal(err)
				}
				return lostReply
			}
			if id != exactID || !reflect.DeepEqual(command, exactCommand) {
				t.Fatalf("replay changed derived write: %s, %+v", id, command)
			}
			return local.Apply(ctx, id, command)
		},
	}, cfg)
	player := join(t, game, "actor", foundation.Vec2{})
	first := addNPC(t, game, "first", foundation.Vec2{X: 1})
	second := addNPC(t, game, "second", foundation.Vec2{X: 2})
	req := profile.StrikeRequest{ID: "same-hit", Target: first}
	if err := game.Strike(ctx, player, req); !errors.Is(err, lostReply) {
		t.Fatalf("first strike = %v", err)
	}
	for range 2 {
		if err := game.Strike(ctx, player, req); err != nil {
			t.Fatal(err)
		}
	}
	if got := readComponent(t, local, first, mmo.HealthKey); got != "90" || calls != 2 {
		t.Fatalf("settled health = %s, delivery attempts = %d", got, calls)
	}
	req.Target = second
	if err := game.Strike(ctx, player, req); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("replayed operation changed target: %v", err)
	}
	if got := readComponent(t, local, second, mmo.HealthKey); got != "100" {
		t.Fatalf("unstruck NPC health = %s", got)
	}
}

func TestStrikeCannotOverwriteNewerTargetView(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	changed := false
	game := createGame(t, hookRuntime{
		Runtime: local,
		apply: func(ctx context.Context, id string, command entity.Command) error {
			if !changed {
				changed = true
				if err := local.Apply(ctx, "move-right-before-compare", entity.Command{
					Target: command.Target, Kind: entity.Move, Vector: foundation.Vec2{X: 2},
				}); err != nil {
					t.Fatal(err)
				}
			}
			return local.Apply(ctx, id, command)
		},
	}, cfg)
	player := join(t, game, "actor", foundation.Vec2{})
	target := addNPC(t, game, "target", foundation.Vec2{X: 1})
	stale := profile.StrikeRequest{ID: "before-move", Target: target}
	for range 2 {
		if err := game.Strike(ctx, player, stale); !errors.Is(err, entity.ErrVersionConflict) {
			t.Fatalf("stale prepared strike = %v", err)
		}
	}
	if got := readComponent(t, local, target, mmo.HealthKey); got != "100" {
		t.Fatalf("stale strike changed health to %s", got)
	}
	if err := game.Strike(ctx, player, profile.StrikeRequest{ID: "after-move", Target: target}); err != nil {
		t.Fatal(err)
	}
	if got := readComponent(t, local, target, mmo.HealthKey); got != "90" {
		t.Fatalf("fresh strike failed to settle health to 90: %s", got)
	}
}
