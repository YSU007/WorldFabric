package slg

import (
	"context"
	"errors"
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

type BattleRequest struct {
	ID     string              `json:"id"`
	Troop  foundation.EntityID `json:"troop"`
	Target foundation.EntityID `json:"target"`
}

// Battle samples both routes at one simulation time. The target authority
// applies damage only while the source anchor and target view still match.
func (g *Game) Battle(ctx context.Context, actor string, request BattleRequest) error {
	if request.Troop == 0 || request.Target == 0 || request.Troop == request.Target {
		return profile.ErrInput
	}
	runtime, ok := g.runtime.(profile.ConditionedRuntime)
	if !ok {
		return profile.ErrConditionedUnsupported
	}
	intent := struct {
		Kind  string
		Troop foundation.EntityID
	}{"battle", request.Troop}
	return g.runOperation(ctx, actor, request.Target, request.ID, intent, func(id, _ string) (func(context.Context) error, error) {
		source, anchor, err := runtime.ObserveCommandSource(ctx, request.Troop)
		if err != nil {
			return nil, err
		}
		if anchor.Source != request.Troop {
			return nil, profile.ErrUnavailable
		}
		_, sourceRoute, err := g.troopViewRoute(source, request.Troop)
		if err != nil {
			return nil, err
		}
		if string(source.Components[OwnerKey]) != actor {
			return nil, profile.ErrDenied
		}
		if sourceUnits, err := parseUnits(source); err != nil || sourceUnits == 0 {
			return nil, errors.Join(profile.ErrDenied, err)
		}
		target, targetRoute, err := g.readTroop(ctx, request.Target)
		if err != nil {
			return nil, err
		}
		now := g.config.Now().UTC()
		source.Position = sourceRoute.position(source.Position, now)
		target.Position = targetRoute.position(target.Position, now)
		if string(target.Components[OwnerKey]) == actor || !g.config.Visibility(actor, target) ||
			math.Hypot(source.Position.X-target.Position.X, source.Position.Y-target.Position.Y) > g.config.BattleRange {
			return nil, profile.ErrDenied
		}
		targetUnits, err := parseUnits(target)
		if err != nil || targetUnits == 0 {
			return nil, errors.Join(profile.ErrDenied, err)
		}
		settlement := entity.ConditionedCommand{Source: anchor, Command: entity.Command{
			Target: target.ID, Kind: entity.SetComponent, Key: UnitsKey,
			ExpectedViewVersion: target.Version, Component: number(targetUnits - min(targetUnits, g.config.BattleDamage)),
		}}
		if err := settlement.Validate(); err != nil {
			return nil, profile.ErrUnavailable
		}
		return func(ctx context.Context) error { return runtime.ApplyConditioned(ctx, id, settlement) }, nil
	})
}
