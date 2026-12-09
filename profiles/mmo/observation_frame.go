package mmo

import (
	"cmp"
	"context"
	"errors"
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
	game    *Game
	views   []entity.View
	byID    map[foundation.EntityID]int
	tree    framePointIndex
	indexed *profile.IndexedSnapshot
}

type framePointIndex interface {
	Visit(foundation.Bounds, func(spatial.Point) bool) bool
	Nearest([]spatial.Neighbor, foundation.Vec2, float64, int, func(spatial.Point, float64) bool) []spatial.Neighbor
}

// Len returns the number of public entity views sampled for this frame.
func (f *ObservationFrame) Len() int {
	if f.indexed != nil {
		return f.indexed.Len()
	}
	return len(f.views)
}

func (f *ObservationFrame) view(id foundation.EntityID) (entity.View, bool) {
	if f.indexed != nil {
		return f.indexed.View(id)
	}
	pos, found := f.byID[id]
	if !found {
		return entity.View{}, false
	}
	return f.views[pos], true
}

func (f *ObservationFrame) detached(view entity.View) entity.View {
	if f.indexed != nil {
		return view // IndexedSnapshot.View already returns owned public data.
	}
	return view.Clone()
}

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
	if runtime, ok := g.runtime.(profile.IndexedSnapshotRuntime); ok {
		indexed, err := runtime.QueryIndexedSnapshot(ctx, g.config.Bounds)
		if err == nil {
			return &ObservationFrame{game: g, tree: indexed, indexed: indexed}, nil
		}
		if !errors.Is(err, profile.ErrIndexedSnapshotUnsupported) {
			return nil, err
		}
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
	p := f.game.player(id)
	if p == nil {
		return nil, entity.ErrNotFound
	}
	player, found := f.view(id)
	if !found {
		// One worker may have removed a migrated player before another
		// worker has published it. Resolve the live player independently.
		return f.game.Observe(ctx, id, previous)
	}
	if !validPlayerView(player, id) {
		return nil, entity.ErrNotFound
	}
	settings := f.game.playerAOI(p).settings
	outer := settings.Radius + settings.Hysteresis
	region, err := interest.Circle(player.Position, outer)
	if err != nil {
		return nil, err
	}
	box := region.Bounds()
	indexedDefault := f.indexed != nil && f.game.defaultVisibility
	visible := func(point spatial.Point, dist float64) (entity.View, bool) {
		radius := settings.Radius
		if _, seen := previous[point.ID]; seen {
			radius = outer
		}
		if ctx.Err() != nil || dist > radius || !box.Contains(point.Position) {
			return entity.View{}, false
		}
		if indexedDefault {
			kind, found := f.indexed.Kind(point.ID)
			return entity.View{}, found && defaultVisibleKind(kind)
		}
		target, found := f.view(point.ID)
		return target, found && f.game.config.Visibility(player, target)
	}

	var views []entity.View
	if limit := settings.MaxEntities; limit == 0 {
		f.tree.Visit(box, func(point spatial.Point) bool {
			if target, ok := visible(point, distance(player.Position, point.Position)); ok {
				if indexedDefault {
					target, _ = f.view(point.ID)
				}
				views = append(views, f.detached(target))
			}
			return ctx.Err() == nil
		})
	} else {
		self := spatial.Point{ID: id, Position: player.Position}
		var selfView entity.View
		selfCount := 0
		if target, ok := visible(self, 0); ok {
			if indexedDefault {
				target = player
			}
			selfView = f.detached(target)
			selfCount = 1
			limit--
		}
		neighbors := f.tree.Nearest(nil, player.Position, outer, limit, func(point spatial.Point, dist float64) bool {
			if point.ID == id {
				return false
			}
			_, ok := visible(point, dist)
			return ok
		})
		views = make([]entity.View, len(neighbors)+selfCount)
		if selfCount != 0 {
			views[0] = selfView
		}
		for i, neighbor := range neighbors {
			target, _ := f.view(neighbor.ID)
			views[i+selfCount] = f.detached(target)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(views, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	return views, nil
}
