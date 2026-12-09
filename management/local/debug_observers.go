package local

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/internal/debugobs"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) DebugObservers(ctx context.Context, q v1.DebugObserverQuery) (v1.DebugObserverResult, error) {
	if err := q.Validate(); err != nil {
		return v1.DebugObserverResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return v1.DebugObserverResult{}, err
	}
	space, err := b.space(q.World, q.Space)
	if err != nil {
		return v1.DebugObserverResult{}, err
	}
	if !space.DebugObserversEnabled() {
		return v1.DebugObserverResult{}, v1.ErrUnsupported
	}
	out := v1.DebugObserverResult{InstanceID: b.instance, WorldID: q.World, SpaceID: q.Space}
	if q.Density {
		out.Density, err = b.debugObserverDensity(ctx, space, q.Region)
		return out, err
	}
	if len(q.Compare) != 0 {
		out.Comparison, err = debugobs.Compare(ctx, q.Compare, func(ctx context.Context, id uint64) (*v1.DebugObserver, error) {
			return b.inspectDebugObserver(ctx, space, id)
		})
		return out, err
	}
	if q.Observer == 0 {
		out.Target = q.Target
		out.IDs = debugobs.DecimalIDs(space.DebugObserverIDsForTarget(q.Target))
		return out, ctx.Err()
	}
	out.Observer, err = b.inspectDebugObserver(ctx, space, q.Observer)
	return out, err
}

func (b *Backend) inspectDebugObserver(ctx context.Context, space *world.Space, id uint64) (*v1.DebugObserver, error) {
	cursor, ok := space.DebugObserver(id)
	if !ok {
		return nil, v1.ErrNotFound
	}
	var expiry time.Time
	var sampling *v1.DebugObserverSampling
	if b.debugControl != nil {
		var err error
		expiry, sampling, err = b.debugControl.LeaseStatus(ctx, space.ID(), id)
		if err != nil {
			return nil, err
		}
	}
	snapshot, err := cursor.InspectContext(ctx)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || !expiry.IsZero() && !time.Now().Before(expiry) {
		return nil, v1.ErrNotFound
	}
	projected := debugobs.Projection(snapshot, v1.DebugObserverLogicalEntities)
	projected.LeaseExpiresAt = expiry
	projected.Sampling = debugobs.CurrentSampling(snapshot, sampling)
	return projected, nil
}

func (b *Backend) debugObserverDensity(ctx context.Context, space *world.Space, region *foundation.Bounds) (*v1.DebugObserverDensity, error) {
	ids := space.DebugObserverIDs()
	locations := make([]world.DebugObserverLocation, 0, len(ids))
	for _, id := range ids {
		cursor, present := space.DebugObserver(id)
		if !present {
			continue
		}
		var expires time.Time
		if b.debugControl != nil {
			var err error
			expires, _, err = b.debugControl.LeaseStatus(ctx, space.ID(), id)
			if err != nil {
				return nil, err
			}
		}
		location, err := cursor.InspectLocation(ctx)
		if errors.Is(err, world.ErrObserverClosed) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if expires.IsZero() || time.Now().Before(expires) {
			locations = append(locations, location)
		}
	}
	locations, scope := debugobs.RegionLocations(locations, region)
	sample, err := space.LocateDebugObserverSamples(ctx, locations)
	if err != nil {
		return nil, normalize(err)
	}
	out := debugobs.DensityGrid(sample)
	out.Region = scope
	if !out.Valid() {
		return nil, v1.ErrUnavailable
	}
	return &out, nil
}
