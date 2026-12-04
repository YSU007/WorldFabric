package meshreplica

import (
	"context"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
)

// Inspect visits a bounded slice of the published canonical views without
// copying component payloads. The caller receives the publication sequence
// and count from under the same feed lock.
func (f *Feed) Inspect(ctx context.Context, bounds foundation.Bounds, budget int, collect func(ghost.Replica)) (uint64, int, error) {
	if err := ctxlock.RLock(ctx, &f.mu); err != nil {
		return 0, 0, err
	}
	defer f.mu.RUnlock()
	visit := func(id foundation.EntityID) {
		replica := f.views[id]
		replica.View.Components = nil
		collect(replica)
	}
	if f.candidates != nil {
		if err := f.candidates.grid.VisitBounds(ctx, bounds, &budget, visit); err != nil {
			return 0, 0, err
		}
	} else {
		if len(f.views) > budget {
			return 0, 0, spatial.ErrQueryBudget
		}
		for id, replica := range f.views {
			if err := ctx.Err(); err != nil {
				return 0, 0, err
			}
			if bounds.Contains(replica.View.Position) {
				visit(id)
			}
		}
	}
	return f.sequence, len(f.views), nil
}
