package slg_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

type battleConditionedHook struct {
	*profile.Local
	apply func(context.Context, string, entity.ConditionedCommand) error
}

func (r battleConditionedHook) ApplyConditioned(ctx context.Context, id string, command entity.ConditionedCommand) error {
	return r.apply(ctx, id, command)
}

func TestBattleFencesSourceAndTargetChangesAtSettlement(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		mutate func(*profile.Local, *slg.Game, slg.BattleRequest) error
	}{
		{
			name: "source crosses into another cell",
			mutate: func(local *profile.Local, _ *slg.Game, req slg.BattleRequest) error {
				return local.Apply(ctx, "retreat", entity.Command{
					Target: req.Troop, Kind: entity.Move, Vector: foundation.Vec2{X: 9},
				})
			},
		},
		{
			name: "source pauses in place",
			mutate: func(_ *profile.Local, g *slg.Game, req slg.BattleRequest) error {
				return g.Pause(ctx, "blue", slg.MarchControlRequest{ID: "pause-march", Troop: req.Troop})
			},
		},
		{
			name: "source owner loses permission",
			mutate: func(local *profile.Local, _ *slg.Game, req slg.BattleRequest) error {
				return local.Apply(ctx, "reassign-source", entity.Command{
					Target: req.Troop, Kind: entity.SetComponent, Key: slg.OwnerKey,
					Component: entity.Component{Public: true, Data: []byte("red")},
				})
			},
		},
		{
			name: "target changes while source stays unchanged",
			mutate: func(local *profile.Local, _ *slg.Game, req slg.BattleRequest) error {
				return local.Apply(ctx, "defender-reinforcements", entity.Command{
					Target: req.Target, Kind: entity.SetComponent, Key: slg.UnitsKey,
					Component: entity.Component{Public: true, Data: []byte("30")},
				})
			},
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			f := fixture(t)
			f.config.Visibility = func(string, entity.View) bool { return true }
			base := game(t, f.local, f.config)
			req := slg.BattleRequest{ID: "engage", Troop: troop(t, base, "blue", -1), Target: troop(t, base, "red", 1)}
			if err := base.March(ctx, "blue", slg.MarchRequest{ID: "moving", Troop: req.Troop, Speed: 2,
				Waypoints: []foundation.Vec2{{X: -9}}}); err != nil {
				t.Fatal(err)
			}
			_, originalAnchor, err := f.local.ObserveCommandSource(ctx, req.Troop)
			if err != nil {
				t.Fatal(err)
			}
			defender := troopState(t, base, "red", req.Target)
			var afterChange entity.View
			calls := 0
			g := game(t, battleConditionedHook{Local: f.local, apply: func(ctx context.Context, id string, c entity.ConditionedCommand) error {
				calls++
				if c.Source != originalAnchor || c.Command.Target != req.Target ||
					c.Command.ExpectedViewVersion != defender.ViewVersion || c.Command.Key != slg.UnitsKey {
					t.Fatalf("unexpected conditioned settlement: %+v", c)
				}
				if err := tt.mutate(f.local, base, req); err != nil {
					t.Fatal(err)
				}
				changed, err := f.local.View(ctx, req.Target)
				if err != nil {
					t.Fatal(err)
				}
				afterChange = changed
				return f.local.ApplyConditioned(ctx, id, c)
			}}, f.config)

			if err := g.Battle(ctx, "blue", req); !errors.Is(err, entity.ErrVersionConflict) {
				t.Fatalf("changed precondition authorized battle: %v", err)
			}
			final, err := f.local.View(ctx, req.Target)
			if err != nil {
				t.Fatal(err)
			}
			if calls != 1 || !reflect.DeepEqual(final, afterChange) {
				t.Fatalf("rejected battle changed defender: calls=%d before=%+v after=%+v", calls, afterChange, final)
			}
		})
	}
}

func TestBattleReplaysExactConditionAfterUnknownCommitReply(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.Visibility = func(string, entity.View) bool { return true }
	base := game(t, f.local, f.config)
	req := slg.BattleRequest{ID: "settle-once", Troop: troop(t, base, "blue", -1), Target: troop(t, base, "red", 1)}
	initial := troopState(t, base, "red", req.Target)
	lost := errors.New("successful battle reply lost")
	var operationID string
	var admitted entity.ConditionedCommand
	calls := 0
	g := game(t, battleConditionedHook{Local: f.local, apply: func(ctx context.Context, id string, c entity.ConditionedCommand) error {
		calls++
		if calls == 1 {
			operationID, admitted = id, c
		} else if id != operationID || !reflect.DeepEqual(c, admitted) {
			t.Fatalf("replay changed operation identity or the original source anchor: %s %+v", id, c)
		}
		if err := f.local.ApplyConditioned(ctx, id, c); err != nil {
			return err
		}
		if calls == 1 {
			if err := f.local.Apply(ctx, "retreat-after-commit", entity.Command{
				Target: req.Troop, Kind: entity.Move, Vector: foundation.Vec2{X: 9},
			}); err != nil {
				t.Fatal(err)
			}
			return lost
		}
		return nil
	}}, f.config)

	if err := g.Battle(ctx, "blue", req); !errors.Is(err, lost) {
		t.Fatalf("first battle reply = %v", err)
	}
	source, currentAnchor, err := f.local.ObserveCommandSource(ctx, req.Troop)
	if err != nil || source.Position.X != 9 || currentAnchor.Epoch == admitted.Source.Epoch {
		t.Fatalf("source did not migrate after the first write: %+v %+v %v", source, currentAnchor, err)
	}
	settled := troopState(t, base, "red", req.Target)
	if settled.Units != 15 || settled.ViewVersion != initial.ViewVersion+1 {
		t.Fatalf("first attempt did not settle exactly once: %+v", settled)
	}
	for range 2 {
		if err := g.Battle(ctx, "blue", req); err != nil {
			t.Fatalf("retry could not resolve the existing receipt after retreat: %v", err)
		}
	}
	if replay := troopState(t, base, "red", req.Target); calls != 2 || !reflect.DeepEqual(replay, settled) {
		t.Fatalf("duplicate battle changed the defender: calls=%d committed=%+v replay=%+v", calls, settled, replay)
	}
	fresh := req
	fresh.ID = "after-retreat"
	if err := g.Battle(ctx, "blue", fresh); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("fresh action accepted use of the out-of-range source: %v", err)
	}
}

func TestBattleRejectsRuntimeWithoutConditionedSettlement(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.Visibility = func(string, entity.View) bool { return true }
	legacy := struct{ profile.PlanRuntime }{f.local}
	g := game(t, legacy, f.config)
	req := slg.BattleRequest{ID: "unsupported", Troop: troop(t, g, "blue", -1), Target: troop(t, g, "red", 1)}
	before := troopState(t, g, "red", req.Target)
	if err := g.Battle(ctx, "blue", req); !errors.Is(err, profile.ErrConditionedUnsupported) {
		t.Fatalf("legacy runtime settlement = %v", err)
	}
	if after := troopState(t, g, "red", req.Target); !reflect.DeepEqual(after, before) {
		t.Fatalf("unsupported runtime changed the defender: %+v -> %+v", before, after)
	}
}

func TestBattleDoesNotSettleAgainAfterLegacyReceipt(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	f.config.Visibility = func(string, entity.View) bool { return true }
	base := game(t, f.local, f.config)
	req := slg.BattleRequest{ID: "before-upgrade", Troop: troop(t, base, "blue", -1), Target: troop(t, base, "red", 1)}
	lost := errors.New("legacy reply lost")
	legacyWriter := game(t, battleConditionedHook{Local: f.local, apply: func(ctx context.Context, id string, c entity.ConditionedCommand) error {
		// The previous Profile used this stable ID and wrote the target command
		// directly. Seed a real receipt with that command format.
		if err := f.local.Apply(ctx, id, c.Command); err != nil {
			return err
		}
		return lost
	}}, f.config)
	if err := legacyWriter.Battle(ctx, "blue", req); !errors.Is(err, lost) {
		t.Fatalf("legacy write = %v", err)
	}
	settled := troopState(t, base, "red", req.Target)
	if settled.Units != 15 {
		t.Fatalf("legacy receipt was not accompanied by one settlement: %+v", settled)
	}
	upgraded := game(t, f.local, f.config)
	if err := upgraded.Battle(ctx, "blue", req); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("conditioned write reused an incompatible legacy receipt: %v", err)
	}
	if replay := troopState(t, upgraded, "red", req.Target); !reflect.DeepEqual(replay, settled) {
		t.Fatalf("legacy receipt conflict resulted in another write: %+v -> %+v", settled, replay)
	}
}
