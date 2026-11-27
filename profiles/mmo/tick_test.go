package mmo_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

func TestNPCPatrolIsDeterministicAndSkipsUnchangedVelocity(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.NPCSpeed = 2
	trace := func() []foundation.Vec2 {
		_, local := localWorld(t, cfg.TickInterval)
		calls := 0
		game := createGame(t, hookRuntime{
			Runtime: local,
			apply: func(ctx context.Context, id string, command entity.Command) error {
				if command.Kind != entity.SetVelocity || command.ExpectedViewVersion == 0 {
					t.Fatalf("invalid fallback patrol command: %+v", command)
				}
				calls++
				return local.Apply(ctx, id, command)
			},
		}, cfg)
		id := addNPC(t, game, "patrol", foundation.Vec2{})
		positions := make([]foundation.Vec2, 0, 7)
		for range 7 {
			if err := game.Step(ctx); err != nil {
				t.Fatal(err)
			}
			view, err := local.View(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			positions = append(positions, view.Position)
		}
		if calls != 5 {
			t.Fatalf("patrol applied %d velocity commands", calls)
		}
		return positions
	}
	want := []foundation.Vec2{{X: 2}, {X: 3}, {X: 3, Y: 2}, {X: 3, Y: 3}, {X: 1, Y: 3}, {X: -1, Y: 3}, {X: -3, Y: 3}}
	a, b := trace(), trace()
	if !reflect.DeepEqual(a, b) || !reflect.DeepEqual(a, want) {
		t.Fatalf("patrol runs %v and %v, want %v", a, b, want)
	}
}

func TestNPCSystemLaneDoesNotConsumeBusinessReceipts(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval, profile.WithReceiptLimit(1))
	game := createGame(t, local, cfg)
	id := addNPC(t, game, "worker", foundation.Vec2{})
	if err := local.Apply(ctx, "business-slot", entity.Command{Target: id, Kind: entity.SetComponent, Key: "internal"}); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if err := game.Step(ctx); err != nil {
			t.Fatalf("patrol failed after business cap was reached: %v", err)
		}
	}
	view, err := local.View(ctx, id)
	if err != nil || view.Position != (foundation.Vec2{X: 3, Y: 3}) {
		t.Fatalf("system patrol result = %+v, %v", view, err)
	}
}

type hookedSystem struct {
	profile.Runtime
	profile.SystemRuntime
	apply func(context.Context, entity.Command) error
}

func (s hookedSystem) ApplySystem(ctx context.Context, command entity.Command) error {
	return s.apply(ctx, command)
}

func TestNPCSystemMutationChecksPrivateStateVersion(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	disputed := false
	game := createGame(t, hookedSystem{
		Runtime: local, SystemRuntime: local,
		apply: func(ctx context.Context, command entity.Command) error {
			if command.ExpectedVersion == 0 || command.ExpectedViewVersion != 0 {
				t.Fatalf("system patrol did not use authority state CAS: %+v", command)
			}
			if !disputed {
				disputed = true
				if err := local.Apply(ctx, "private-update", entity.Command{
					Target: command.Target, Kind: entity.SetComponent, Key: "private-cas",
				}); err != nil {
					t.Fatal(err)
				}
			}
			return local.ApplySystem(ctx, command)
		},
	}, cfg)
	id := addNPC(t, game, "worker", foundation.Vec2{})
	if err := game.Step(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := local.View(ctx, id)
	if err != nil || first.Position != (foundation.Vec2{}) {
		t.Fatalf("stale system state moved NPC: %+v, %v", first, err)
	}
	if err := game.Step(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := local.View(ctx, id)
	if err != nil || next.Position != (foundation.Vec2{X: 1}) {
		t.Fatalf("next tick did not re-evaluate NPC motion: %+v, %v", next, err)
	}
}

type tickingRuntime struct {
	profile.Runtime
	stop context.CancelFunc
}

func (r tickingRuntime) Advance(ctx context.Context) error {
	err := r.Runtime.Advance(ctx)
	r.stop()
	return err
}

func TestMMORunsAConfiguredFixedTickAndStopsOnCancellation(t *testing.T) {
	ctx, limit := context.WithTimeout(context.Background(), 2*time.Second)
	defer limit()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	cfg := mmoConfig()
	cfg.TickInterval = 10 * time.Millisecond
	space, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, tickingRuntime{Runtime: local, stop: stop}, cfg)
	if err := game.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled tick runner: %v", err)
	}
	if tick, now := space.Time(); tick != 1 || now != foundation.SimTime(cfg.TickInterval) {
		t.Fatalf("fixed tick: %d at %v", tick, now)
	}
}
