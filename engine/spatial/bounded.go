package spatial

import (
	"context"
	"errors"

	"distributed_world_engine/engine/foundation"
)

// ErrQueryBudget indicates that a spatial read would exceed its work budget.
var ErrQueryBudget = errors.New("spatial query work budget exceeded")

// BoundedIndex is an optional inspection extension for an Index. VisitBounds
// charges buckets and tested points to the caller's shared budget. It returns
// ErrQueryBudget if the full result could not be visited.
type BoundedIndex interface {
	VisitBounds(context.Context, foundation.Bounds, *int, func(foundation.EntityID)) error
}

func (g *Grid) VisitBounds(ctx context.Context, bounds foundation.Bounds, remaining *int, visit func(foundation.EntityID)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !bounds.Valid() || len(g.points) == 0 {
		return nil
	}
	charge := func() error {
		if *remaining <= 0 {
			return ErrQueryBudget
		}
		*remaining -= 1
		return ctx.Err()
	}
	lo, loErr := foundation.LocateGrid(bounds.Min, g.size)
	hi, hiErr := foundation.LocateGrid(bounds.Max, g.size)
	width, height := hi.X-lo.X+1, hi.Y-lo.Y+1
	if loErr != nil || hiErr != nil || width > int64(len(g.points))/height {
		for id, point := range g.points {
			if err := charge(); err != nil {
				return err
			}
			if bounds.Contains(point.position) {
				visit(id)
			}
		}
		return nil
	}
	for x := lo.X; x <= hi.X; x++ {
		for y := lo.Y; y <= hi.Y; y++ {
			if err := charge(); err != nil {
				return err
			}
			for id := range g.buckets[foundation.GridCoord{X: x, Y: y}] {
				if err := charge(); err != nil {
					return err
				}
				if bounds.Contains(g.points[id].position) {
					visit(id)
				}
			}
		}
	}
	return nil
}
