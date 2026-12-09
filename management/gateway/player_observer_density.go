package gateway

import (
	"context"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/internal/debugobs"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) PlayerObserverDensity(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID) (v1.PlayerObserverDensity, error) {
	return b.playerObserverDensity(ctx, worldID, spaceID, nil)
}

func (b *Backend) PlayerObserverDensityInRegion(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID, region foundation.Bounds) (v1.PlayerObserverDensity, error) {
	return b.playerObserverDensity(ctx, worldID, spaceID, &region)
}

func (b *Backend) playerObserverDensity(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID, region *foundation.Bounds) (v1.PlayerObserverDensity, error) {
	if b.world != worldID || b.space != spaceID {
		return v1.PlayerObserverDensity{}, v1.ErrNotFound
	}
	if b.ingress == nil || !b.gateway.HasPlayerObserverSamples() {
		return v1.PlayerObserverDensity{}, v1.ErrUnsupported
	}
	layout, revision, err := b.observerDensityLayout(ctx)
	if err != nil {
		return v1.PlayerObserverDensity{}, err
	}
	samples, err := b.gateway.PlayerObserverCenters(ctx)
	if err != nil {
		return v1.PlayerObserverDensity{}, debugobs.ManagementError(err)
	}
	locations := make([]world.ObserverLocation, 0, len(samples.Centers))
	for _, sample := range samples.Centers {
		locations = append(locations, world.ObserverLocation{Center: sample.Position, Enabled: true, SampledAt: sample.At})
	}
	locations, selection := debugobs.RegionLocations(locations, region)
	grouped, err := world.LocateObserverSamplesInLayout(ctx, revision, layout, locations)
	if err != nil {
		return v1.PlayerObserverDensity{}, debugobs.ManagementError(err)
	}
	return debugobs.PlayerDensityResult(v1.ControlScope{InstanceID: b.instance, WorldID: b.world, SpaceID: b.space},
		samples.Open, grouped, selection)
}
