package mmo

import (
	"cmp"
	"container/heap"
	"context"
	"math"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
)

// Observe computes the authorized visible set from the player's position. New
// targets use the inner radius. Previously visible targets use the exit radius.
// With a configured limit, the observer occupies one slot when visible and
// remaining slots go to the nearest authorized targets. The runtime query still
// examines the full exit region.
func (g *Game) Observe(ctx context.Context, id foundation.EntityID, previous map[foundation.EntityID]struct{}) ([]entity.View, error) {
	return g.observe(ctx, id, previous, g.runtime.Query)
}

func (g *Game) ObserveSession(ctx context.Context, id foundation.EntityID, previous map[foundation.EntityID]struct{},
	observer *profile.Observer,
) ([]entity.View, error) {
	if runtime, ok := g.runtime.(profile.ObservationRuntime); ok {
		return g.observe(ctx, id, previous, func(ctx context.Context, region interest.Region) ([]entity.View, error) {
			return runtime.QueryObserved(ctx, observer, region)
		})
	}
	return g.Observe(ctx, id, previous)
}

func (g *Game) ReleaseObservation(ctx context.Context, observer *profile.Observer) {
	if runtime, ok := g.runtime.(profile.ObservationRuntime); ok {
		runtime.ReleaseObservation(ctx, observer)
	}
}

func (g *Game) observe(ctx context.Context, id foundation.EntityID, previous map[foundation.EntityID]struct{},
	query func(context.Context, interest.Region) ([]entity.View, error),
) ([]entity.View, error) {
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
	candidates, err := query(ctx, region)
	if err != nil {
		return nil, err
	}
	visible := candidates[:0]
	var nearest rankedViews
	if limit := g.config.AOIMaxEntities; limit > 0 && limit < len(candidates) {
		nearest = make(rankedViews, 0, limit)
	}
	for _, candidate := range candidates {
		radius := g.config.AOIRadius
		if _, seen := previous[candidate.ID]; seen {
			radius = outer
		}
		dist := distance(player.Position, candidate.Position)
		if !(dist <= radius) || !g.config.Visibility(player, candidate) {
			continue
		}
		if nearest == nil {
			visible = append(visible, candidate)
		} else {
			nearest.keep(rankedView{view: candidate, distance: dist, observer: candidate.ID == id})
		}
	}
	if nearest != nil {
		visible = make([]entity.View, len(nearest))
		for i, candidate := range nearest {
			visible[i] = candidate.view
		}
	}
	slices.SortFunc(visible, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return visible, nil
}

type rankedView struct {
	view     entity.View
	distance float64
	observer bool
}

func compareRank(a, b rankedView) int {
	if a.observer != b.observer {
		if a.observer {
			return -1
		}
		return 1
	}
	return cmp.Or(cmp.Compare(a.distance, b.distance), cmp.Compare(a.view.ID, b.view.ID))
}

// rankedViews is a bounded heap whose root is the least preferred target.
type rankedViews []rankedView

func (h *rankedViews) keep(candidate rankedView) {
	if len(*h) < cap(*h) {
		*h = append(*h, candidate)
		if len(*h) == cap(*h) {
			heap.Init(h)
		}
		return
	}
	if compareRank(candidate, (*h)[0]) < 0 {
		(*h)[0] = candidate
		heap.Fix(h, 0)
	}
}

func (h rankedViews) Len() int           { return len(h) }
func (h rankedViews) Less(i, j int) bool { return compareRank(h[i], h[j]) > 0 }
func (h rankedViews) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *rankedViews) Push(v any)        { *h = append(*h, v.(rankedView)) }

func (h *rankedViews) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = rankedView{}
	*h = (*h)[:last]
	return v
}

func distance(a, b foundation.Vec2) float64 {
	return math.Hypot(a.X-b.X, a.Y-b.Y)
}
