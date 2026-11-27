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
	target   foundation.EntityID
	command  entity.Command
	complete bool
}

// Strike takes public snapshots, checks target visibility and range, and
// conditionally updates one target's health. The target view version is the
// write precondition. The attacker's position is the snapshot at acceptance.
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
		command, err := g.prepareStrike(ctx, id, request.Target)
		if err != nil {
			return err
		}
		receipt = strikeReceipt{target: request.Target, command: command}
		p.strikes[request.ID] = receipt
	}
	if err := g.runtime.Apply(ctx, operationID("strike", id, request.ID), receipt.command); err != nil {
		return err
	}
	receipt.complete = true
	p.strikes[request.ID] = receipt
	return nil
}

func (g *Game) prepareStrike(ctx context.Context, id, targetID foundation.EntityID) (entity.Command, error) {
	player, err := g.playerView(ctx, id)
	if err != nil {
		return entity.Command{}, err
	}
	if hp, valid := health(player); !valid || hp == 0 {
		return entity.Command{}, ErrDefeated
	}

	target, err := g.runtime.View(ctx, targetID)
	if errors.Is(err, entity.ErrNotFound) {
		return entity.Command{}, ErrTarget
	}
	if err != nil {
		return entity.Command{}, err
	}
	if target.ID != targetID || target.Version == 0 || !target.Position.Valid() || !g.config.Visibility(player, target) {
		return entity.Command{}, ErrTarget
	}
	targetHealth, valid := health(target)
	if !valid {
		return entity.Command{}, ErrTarget
	}
	if targetHealth == 0 {
		return entity.Command{}, ErrDefeated
	}
	if distance(player.Position, target.Position) > g.config.AttackRange {
		return entity.Command{}, ErrOutOfReach
	}
	damage := min(targetHealth, g.config.AttackDamage)
	return entity.Command{Target: targetID, Kind: entity.SetComponent, Key: HealthKey,
		Component: healthComponent(targetHealth - damage), ExpectedViewVersion: target.Version}, nil
}
