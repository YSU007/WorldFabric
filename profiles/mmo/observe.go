package mmo

import (
	"cmp"
	"context"
	"math"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

// Observe computes the authorized visible set from the player's position. New
// targets use the inner radius. Previously visible targets use the exit radius.
func (g *Game) Observe(ctx context.Context, id foundation.EntityID, previous map[foundation.EntityID]struct{}) ([]entity.View, error) {
	if g.player(id) == nil {
		return nil, entity.ErrNotFound
	}
	player, err := g.playerView(ctx, id)
	if err != nil {
		return nil, err
	}
	outer := g.config.AOIRadius + g.config.AOIHysteresis
	region, err := interest.Circle(player.Position, outer)
	if err != nil {
		return nil, err
	}
	candidates, err := g.runtime.Query(ctx, region)
	if err != nil {
		return nil, err
	}
	visible := candidates[:0]
	for _, candidate := range candidates {
		radius := g.config.AOIRadius
		if _, seen := previous[candidate.ID]; seen {
			radius = outer
		}
		if distance(player.Position, candidate.Position) <= radius && g.config.Visibility(player, candidate) {
			visible = append(visible, candidate)
		}
	}
	slices.SortFunc(visible, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return visible, nil
}

func distance(a, b foundation.Vec2) float64 {
	return math.Hypot(a.X-b.X, a.Y-b.Y)
}
