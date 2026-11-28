package authority

import (
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/protocol/mesh"
)

// validateStickyResizeShape compares validated layouts with the same world
// bounds and barriers. Splits and merges require one rectangular survivor.
func validateStickyResizeShape(live, proposed mesh.Topology) (added, removed *mesh.Assignment, err error) {
	remaining := make(map[foundation.CellID]*mesh.Assignment, len(live.Assignments))
	for i := range live.Assignments {
		a := &live.Assignments[i]
		remaining[a.Cell] = a
	}

	var before, after *mesh.Assignment
	changed := 0
	for i := range proposed.Assignments {
		next := &proposed.Assignments[i]
		prev, exists := remaining[next.Cell]
		if !exists {
			if added != nil {
				return nil, nil, ErrConflict
			}
			added = next
			continue
		}
		delete(remaining, next.Cell)
		if prev.Node != next.Node || prev.Zone != next.Zone {
			return nil, nil, ErrConflict
		}
		if prev.Bounds != next.Bounds {
			changed++
			before, after = prev, next
		}
	}

	if changed == 0 || len(remaining) > 1 || (added != nil && len(remaining) != 0) {
		return nil, nil, ErrConflict
	}
	for _, a := range remaining {
		removed = a
	}
	if added != nil && (changed != 1 || !stickyRectangularUnion(before.Bounds, after.Bounds, added.Bounds)) {
		return nil, nil, ErrConflict
	}
	if removed != nil && (changed != 1 || !stickyRectangularUnion(after.Bounds, before.Bounds, removed.Bounds)) {
		return nil, nil, ErrConflict
	}
	return added, removed, nil
}

func stickyRectangularUnion(whole, a, b foundation.Bounds) bool {
	if !partition.Mergeable(a, b) {
		return false
	}
	return whole == (foundation.Bounds{
		Min: foundation.Vec2{X: min(a.Min.X, b.Min.X), Y: min(a.Min.Y, b.Min.Y)},
		Max: foundation.Vec2{X: max(a.Max.X, b.Max.X), Y: max(a.Max.Y, b.Max.Y)},
	})
}
