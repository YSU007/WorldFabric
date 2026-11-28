package mmo

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

// The prepared command stays fixed for retries of an operation ID. This
// preserves the runtime receipt identity if its first reply was lost.
type strikeReceipt struct {
	target    foundation.EntityID
	condition entity.ConditionedCommand
	complete  bool
}

// Strike takes public snapshots, checks target visibility and range, and
// conditionally updates one target's health. Conditioned runtimes fence the
// authoritative attacker observation and target write in one operation.
func (g *Game) Strike(ctx context.Context, id foundation.EntityID, request profile.StrikeRequest) error {
	if !validID(request.ID) || request.Target == 0 || request.Target == id {
		return ErrInput
	}
	p := g.player(id)
	if p == nil {
		return entity.ErrNotFound
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.left {
		return entity.ErrNotFound
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	receipt, exists := p.strikes[request.ID]
	if exists {
		if receipt.target != request.Target {
			return ErrRequestConflict
		}
		if receipt.complete {
			return nil
		}
	} else {
		if len(p.strikes) >= g.config.StrikeHistory {
			return ErrStrikeCapacity
		}
		condition, err := g.prepareStrike(ctx, id, request.Target)
		if err != nil {
			return err
		}
		receipt = strikeReceipt{target: request.Target, condition: condition}
		p.strikes[request.ID] = receipt
	}
	operation := operationID("strike", id, request.ID)
	var err error
	if g.conditioned != nil {
		err = g.conditioned.ApplyConditioned(ctx, operation, receipt.condition)
	} else {
		err = g.runtime.Apply(ctx, operation, receipt.condition.Command)
	}
	if err != nil {
		return err
	}
	receipt.complete = true
	p.strikes[request.ID] = receipt
	return nil
}

func (g *Game) prepareStrike(ctx context.Context, id, targetID foundation.EntityID) (entity.ConditionedCommand, error) {
	var player entity.View
	var anchor entity.ReadAnchor
	var err error
	if g.conditioned != nil {
		player, anchor, err = g.conditioned.ObserveCommandSource(ctx, id)
		if err == nil && anchor.Source != id {
			err = profile.ErrUnavailable
		}
	} else {
		player, err = g.runtime.View(ctx, id)
	}
	if err != nil {
		return entity.ConditionedCommand{}, err
	}
	if !validPlayerView(player, id) {
		return entity.ConditionedCommand{}, entity.ErrNotFound
	}
	if hp, valid := health(player); !valid || hp == 0 {
		return entity.ConditionedCommand{}, ErrDefeated
	}

	target, err := g.runtime.View(ctx, targetID)
	if errors.Is(err, entity.ErrNotFound) {
		return entity.ConditionedCommand{}, ErrTarget
	}
	if err != nil {
		return entity.ConditionedCommand{}, err
	}
	if target.ID != targetID || target.Version == 0 || !target.Position.Valid() || !g.config.Visibility(player, target) {
		return entity.ConditionedCommand{}, ErrTarget
	}
	targetHealth, valid := health(target)
	if !valid {
		return entity.ConditionedCommand{}, ErrTarget
	}
	if targetHealth == 0 {
		return entity.ConditionedCommand{}, ErrDefeated
	}
	if distance(player.Position, target.Position) > g.config.AttackRange {
		return entity.ConditionedCommand{}, ErrOutOfReach
	}
	damage := min(targetHealth, g.config.AttackDamage)
	settlement := entity.ConditionedCommand{
		Source: anchor,
		Command: entity.Command{Target: targetID, Kind: entity.SetComponent, Key: HealthKey,
			Component: healthComponent(targetHealth - damage), ExpectedViewVersion: target.Version},
	}
	if g.conditioned != nil && settlement.Validate() != nil {
		return entity.ConditionedCommand{}, profile.ErrUnavailable
	}
	return settlement, nil
}
