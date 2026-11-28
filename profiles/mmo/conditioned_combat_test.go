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

type conditionedHook struct {
	*profile.Local
	apply func(context.Context, string, entity.ConditionedCommand) error
}

func (r conditionedHook) ApplyConditioned(ctx context.Context, id string, command entity.ConditionedCommand) error {
	return r.apply(ctx, id, command)
}

func TestStrikeRejectsSourceChangeAndKeepsOriginalObservation(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.RequireConditionedStrikes = true
	_, local := localWorld(t, cfg.TickInterval)
	var exact entity.ConditionedCommand
	var operation string
	var attempts int
	game := createGame(t, conditionedHook{Local: local, apply: func(ctx context.Context, id string, condition entity.ConditionedCommand) error {
		attempts++
		switch attempts {
		case 1:
			exact, operation = condition, id
			err := local.Apply(ctx, "retreat", entity.Command{Target: condition.Source.Source, Kind: entity.Move,
				Vector: foundation.Vec2{X: 9}})
			if err != nil {
				t.Fatal(err)
			}
		case 2:
			if id != operation || !reflect.DeepEqual(condition, exact) {
				t.Fatalf("retry refreshed rejected observation: %s %+v", id, condition)
			}
		}
		return local.ApplyConditioned(ctx, id, condition)
	}}, cfg)
	source := join(t, game, "actor", foundation.Vec2{})
	target := addNPC(t, game, "target", foundation.Vec2{X: 1})
	action := profile.StrikeRequest{ID: "before-retreat", Target: target}
	for range 2 {
		if err := game.Strike(ctx, source, action); !errors.Is(err, entity.ErrVersionConflict) {
			t.Fatalf("changed attacker authorized settlement: %v", err)
		}
	}
	if err := game.Strike(ctx, source, profile.StrikeRequest{ID: "after-retreat", Target: target}); !errors.Is(err, mmo.ErrOutOfReach) {
		t.Fatalf("fresh attack from outside range: %v", err)
	}
	if hp := readComponent(t, local, target, mmo.HealthKey); hp != "100" {
		t.Fatalf("rejected attacks dealt damage: %s", hp)
	}
}

func TestStrikeReplaysConditionedReceiptAfterReplyLossAndRetreat(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.RequireConditionedStrikes = true
	_, local := localWorld(t, cfg.TickInterval)
	replyLost := errors.New("lost successful conditioned reply")
	calls := 0
	game := createGame(t, conditionedHook{Local: local, apply: func(ctx context.Context, id string, condition entity.ConditionedCommand) error {
		calls++
		if err := local.ApplyConditioned(ctx, id, condition); err != nil {
			return err
		}
		if calls == 1 {
			err := local.Apply(ctx, "retreat-after-settlement", entity.Command{Target: condition.Source.Source, Kind: entity.Move,
				Vector: foundation.Vec2{X: 9}})
			if err != nil {
				t.Fatal(err)
			}
			return replyLost
		}
		return nil
	}}, cfg)
	source := join(t, game, "actor", foundation.Vec2{})
	target := addNPC(t, game, "target", foundation.Vec2{X: 1})
	action := profile.StrikeRequest{ID: "settle-once", Target: target}
	if err := game.Strike(ctx, source, action); !errors.Is(err, replyLost) {
		t.Fatalf("expected original reply loss, got %v", err)
	}
	for range 2 {
		if err := game.Strike(ctx, source, action); err != nil {
			t.Fatalf("successful receipt failed replay after attacker moved: %v", err)
		}
	}
	if hp := readComponent(t, local, target, mmo.HealthKey); hp != "90" || calls != 2 {
		t.Fatalf("once-only settlement damaged health to %s in %d calls", hp, calls)
	}
}

func TestStrikeCanRequireConditionedRuntime(t *testing.T) {
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	legacy := struct{ profile.Runtime }{local}
	if _, err := mmo.New(legacy, cfg); err != nil {
		t.Fatalf("compatible profile configuration failed: %v", err)
	}
	cfg.RequireConditionedStrikes = true
	if _, err := mmo.New(legacy, cfg); !errors.Is(err, profile.ErrConditionedUnsupported) {
		t.Fatalf("required conditioned runtime was unavailable: %v", err)
	}
	if _, err := mmo.New(local, cfg); err != nil {
		t.Fatalf("local kernel lacks conditioned settlement: %v", err)
	}
}

func TestStrikeDefaultsToConditionedBuiltInLocal(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	cfg.Visibility = func(observer, target entity.View) bool {
		if err := local.Apply(ctx, "source-changed-after-observation", entity.Command{
			Target: observer.ID, Kind: entity.Move, Vector: foundation.Vec2{X: 9},
		}); err != nil {
			t.Fatal(err)
		}
		return true
	}
	game := createGame(t, local, cfg)
	source := join(t, game, "actor", foundation.Vec2{})
	target := addNPC(t, game, "target", foundation.Vec2{X: 1})
	if err := game.Strike(ctx, source, profile.StrikeRequest{ID: "built-in-local", Target: target}); !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("default Local did not check authoritative source: %v", err)
	}
	if hp := readComponent(t, local, target, mmo.HealthKey); hp != "100" {
		t.Fatalf("stale source changed health to %s", hp)
	}
}
