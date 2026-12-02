package profile

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

var ErrIndexedSnapshotUnsupported = errors.New("profile runtime does not support indexed snapshots")

// IndexedSnapshotRuntime optionally captures a complete, immutable rectangular
// observation. A runtime may return ErrIndexedSnapshotUnsupported to use the
// ordinary detached snapshot path.
type IndexedSnapshotRuntime interface {
	QueryIndexedSnapshot(context.Context, foundation.Bounds) (*IndexedSnapshot, error)
}

// IndexedSnapshot exposes detached entity views and point-only spatial reads.
// A published instance can be retained and queried concurrently.
type IndexedSnapshot struct {
	views   []entity.View
	base    *spatial.PointTree
	overlay *spatial.PointTree
	shadow  map[foundation.EntityID]overlayPoint
}

type overlayPoint struct {
	position foundation.Vec2
	present  bool
}

// NewIndexedSnapshot takes ownership of the ordered views and their component
// data. The source must not mutate either after giving them to a snapshot.
func NewIndexedSnapshot(ctx context.Context, views []entity.View) (*IndexedSnapshot, error) {
	points := make([]spatial.Point, len(views))
	for i, view := range views {
		if i%2048 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if i > 0 && view.ID <= views[i-1].ID {
			return nil, spatial.ErrExists
		}
		points[i] = spatial.Point{ID: view.ID, Position: view.Position}
	}
	tree, err := spatial.NewPointTree(points)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &IndexedSnapshot{views: views, base: tree}, nil
}

// Update takes ownership of another complete ordered view of the same scope.
// The source must supply every ID that changed or left since the last view.
func (s *IndexedSnapshot) Update(ctx context.Context, views []entity.View, changed []foundation.EntityID) (*IndexedSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	const maxOverlay = 64 << 10
	limit := min(maxOverlay, max(64, len(views)/8))
	if len(s.shadow) > limit || len(changed) > limit {
		return NewIndexedSnapshot(ctx, views)
	}
	shadow := s.shadow
	changedPositions := false
	for i, id := range changed {
		if i%2048 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		before, had := findSnapshotView(s.views, id)
		after, has := findSnapshotView(views, id)
		if had == has && before.Position == after.Position {
			continue
		}
		if has && !after.Position.Valid() {
			return nil, foundation.ErrCoordinate
		}
		if !changedPositions {
			shadow = maps.Clone(shadow)
			if shadow == nil {
				shadow = make(map[foundation.EntityID]overlayPoint, len(changed))
			}
			changedPositions = true
		}
		shadow[id] = overlayPoint{position: after.Position, present: has}
		if len(shadow) > limit {
			return NewIndexedSnapshot(ctx, views)
		}
	}
	overlay := s.overlay
	if changedPositions {
		points := make([]spatial.Point, 0, len(shadow))
		for id, point := range shadow {
			if point.present {
				points = append(points, spatial.Point{ID: id, Position: point.position})
			}
		}
		var err error
		overlay, err = spatial.NewPointTree(points)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &IndexedSnapshot{views: views, base: s.base, overlay: overlay, shadow: shadow}, nil
}

func findSnapshotView(views []entity.View, id foundation.EntityID) (entity.View, bool) {
	if len(views) != 0 {
		offset := id - views[0].ID
		if offset < foundation.EntityID(len(views)) && views[offset].ID == id {
			return views[offset], true
		}
	}
	index, found := slices.BinarySearchFunc(views, id, func(view entity.View, id foundation.EntityID) int {
		return cmp.Compare(view.ID, id)
	})
	if !found {
		return entity.View{}, false
	}
	return views[index], true
}

func (s *IndexedSnapshot) Len() int { return len(s.views) }

// View returns detached component data, including for unchanged entities.
func (s *IndexedSnapshot) View(id foundation.EntityID) (entity.View, bool) {
	view, found := findSnapshotView(s.views, id)
	return view.Clone(), found
}

// Kind can be checked without copying any component data.
func (s *IndexedSnapshot) Kind(id foundation.EntityID) (string, bool) {
	view, found := findSnapshotView(s.views, id)
	return view.Kind, found
}

func (s *IndexedSnapshot) Visit(bounds foundation.Bounds, visit func(spatial.Point) bool) bool {
	if s.overlay == nil || visit == nil {
		return s.base.Visit(bounds, visit)
	}
	return s.base.Visit(bounds, func(point spatial.Point) bool {
		_, replaced := s.shadow[point.ID]
		return replaced || visit(point)
	}) && s.overlay.Visit(bounds, visit)
}

func (s *IndexedSnapshot) Nearest(dst []spatial.Neighbor, center foundation.Vec2, radius float64, limit int,
	accept func(spatial.Point, float64) bool,
) []spatial.Neighbor {
	if s.overlay == nil {
		return s.base.Nearest(dst, center, radius, limit, accept)
	}
	base := s.base.Nearest(nil, center, radius, limit, func(point spatial.Point, distance float64) bool {
		_, replaced := s.shadow[point.ID]
		return !replaced && (accept == nil || accept(point, distance))
	})
	changed := s.overlay.Nearest(nil, center, radius, limit, accept)
	// The union's first limit entries are present in the sorted local prefixes.
	for remaining := limit; remaining > 0 && (len(base) != 0 || len(changed) != 0); remaining-- {
		if len(changed) == 0 || (len(base) != 0 && cmp.Or(cmp.Compare(base[0].Distance, changed[0].Distance),
			cmp.Compare(base[0].ID, changed[0].ID)) < 0) {
			dst, base = append(dst, base[0]), base[1:]
		} else {
			dst, changed = append(dst, changed[0]), changed[1:]
		}
	}
	return dst
}
