package mmo

import (
	"cmp"
	"context"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/spatial"
)

// ObservationFrame reuses one runtime query of public positions and components
// for several observations in a simulation frame. Returned views are detached
// and the same frame can serve concurrent observers. Capture a fresh frame when
// advancing gameplay, changing permissions, or resynchronizing sessions.
type ObservationFrame struct {
	game  *Game
	views []entity.View
	byID  map[foundation.EntityID]int
	tree  *spatial.PointTree
}

// Len returns the number of public entity views sampled for this frame.
func (f *ObservationFrame) Len() int { return len(f.views) }

// OpenObservationFrame captures the bounded world specified in the profile.
// Runtimes with transport limits can continue using the single-observer path.
func (g *Game) OpenObservationFrame(ctx context.Context) (*ObservationFrame, error) {
	if g.config.Bounds == (foundation.Bounds{}) {
		return nil, ErrConfig
	}
	region, err := interest.Rectangle(g.config.Bounds)
	if err != nil {
		return nil, err
	}
	query := g.runtime.Query
	if runtime, ok := g.runtime.(profile.SnapshotRuntime); ok {
		query = runtime.QuerySnapshot
	}
	views, err := query(ctx, region)
	if err != nil {
		return nil, err
	}
	points := make([]spatial.Point, len(views))
	byID := make(map[foundation.EntityID]int, len(views))
	for i, view := range views {
		points[i] = spatial.Point{ID: view.ID, Position: view.Position}
		byID[view.ID] = i
	}
	tree, err := spatial.NewPointTree(points)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &ObservationFrame{game: g, views: views, byID: byID, tree: tree}, nil
}

// Observe returns the same ID-ordered projection as Game.Observe, evaluated
// against this frame's public state. A live player missing from a sampled
// frame falls back to the authoritative single-observer query.
func (f *ObservationFrame) Observe(ctx context.Context, id foundation.EntityID,
	previous map[foundation.EntityID]struct{},
) ([]entity.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.game.player(id) == nil {
		return nil, entity.ErrNotFound
	}
	pos, found := f.byID[id]
	if !found {
		// One worker may have removed a migrated player before another
		// worker has published it. Resolve the live player independently.
		return f.game.Observe(ctx, id, previous)
	}
	if !validPlayerView(f.views[pos], id) {
		return nil, entity.ErrNotFound
	}
	player := f.views[pos]
	conf := f.game.config
	outer := conf.AOIRadius + conf.AOIHysteresis
	region, err := interest.Circle(player.Position, outer)
	if err != nil {
		return nil, err
	}
	box := region.Bounds()
	accepted := func(point spatial.Point, dist float64) bool {
		radius := conf.AOIRadius
		if _, seen := previous[point.ID]; seen {
			radius = outer
		}
		return ctx.Err() == nil && dist <= radius && box.Contains(point.Position) &&
			conf.Visibility(player, f.views[f.byID[point.ID]])
	}

	var views []entity.View
	if limit := conf.AOIMaxEntities; limit == 0 {
		f.tree.Visit(box, func(point spatial.Point) bool {
			if accepted(point, distance(player.Position, point.Position)) {
				views = append(views, f.views[f.byID[point.ID]].Clone())
			}
			return ctx.Err() == nil
		})
	} else {
		self := spatial.Point{ID: id, Position: player.Position}
		var selfView entity.View
		selfCount := 0
		if accepted(self, 0) {
			selfView = player.Clone()
			selfCount = 1
			limit--
		}
		neighbors := f.tree.Nearest(nil, player.Position, outer, limit, func(point spatial.Point, dist float64) bool {
			return point.ID != id && accepted(point, dist)
		})
		views = make([]entity.View, len(neighbors)+selfCount)
		if selfCount != 0 {
			views[0] = selfView
		}
		for i, neighbor := range neighbors {
			views[i+selfCount] = f.views[f.byID[neighbor.ID]].Clone()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(views, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return views, nil
}
