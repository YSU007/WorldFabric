package local

import (
	"context"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/internal/debugobs"
	"distributed_world_engine/management/internal/traceread"
	v1 "distributed_world_engine/management/v1"
)

// PlayerObserverBinding connects a Profile to its own Space. Read access and
// writes still require independent transport authorization.
type PlayerObserverBinding struct {
	Space      foundation.SpaceID
	Inspection profile.PlayerObserverInspection
	Sample     profile.PlayerObserverSampleReader
	// RetainConfigurationTraces enables the existing bounded local diagnostics
	// buffer for this binding. Leave it disabled on hosts that do not expose traces.
	RetainConfigurationTraces bool
}

func (b *Backend) PlayerObserver(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, entity foundation.EntityID) (v1.PlayerObserver, error) {
	if _, err := b.space(world, space); err != nil {
		return v1.PlayerObserver{}, err
	}
	if b.playerObserver.Inspection == nil || space != b.playerObserver.Space {
		return v1.PlayerObserver{}, v1.ErrUnsupported
	}
	state, err := b.playerObserver.Inspection.InspectPlayerObserver(ctx, entity)
	if err != nil {
		return v1.PlayerObserver{}, playerObserverError(err)
	}
	out := v1.PlayerObserver{ControlScope: v1.ControlScope{InstanceID: b.instance, WorldID: world, SpaceID: space}, Configuration: state}
	if b.playerObserver.Sample != nil {
		if sample, ok := b.playerObserver.Sample.PlayerObserverSample(ctx, entity); ok {
			out.Membership = v1.PlayerObserverMembershipFromSample(sample)
		}
	}
	return out, nil
}

func (b *Backend) playerObserverEventsEnabled(space foundation.SpaceID) bool {
	source, ok := b.playerObserver.Inspection.(profile.PlayerObserverEventSource)
	return ok && space == b.playerObserver.Space && source.PlayerObserverEventsEnabled()
}

func (b *Backend) PlayerObserverControlEnabled() bool {
	control, ok := b.playerObserver.Inspection.(profile.PlayerObserverControl)
	return ok && control.PlayerObserverControlEnabled()
}

func (b *Backend) ManagePlayerObserver(ctx context.Context, target v1.ControlScope, command v1.PlayerObserverCommand) (v1.PlayerObserver, error) {
	if err := command.Validate(); err != nil {
		return v1.PlayerObserver{}, err
	}
	if target.InstanceID != b.instance {
		return v1.PlayerObserver{}, v1.ErrNotFound
	}
	if _, err := b.space(target.WorldID, target.SpaceID); err != nil {
		return v1.PlayerObserver{}, err
	}
	configuration, ok := b.playerObserver.Inspection.(profile.PlayerObserverControl)
	if !ok || target.SpaceID != b.playerObserver.Space || !configuration.PlayerObserverControlEnabled() {
		return v1.PlayerObserver{}, v1.ErrUnsupported
	}
	request := command.ConfigurationRequest()
	ctx = b.observerTraces.WithWorkerTracing(ctx)
	if request.RequestID != "" {
		retriable, ok := configuration.(profile.RetriablePlayerObserverControl)
		if !ok {
			return v1.PlayerObserver{}, v1.ErrUnsupported
		}
		result, err := retriable.ConfigurePlayerObserverRequest(ctx, request, nil)
		if err != nil {
			return v1.PlayerObserver{}, playerObserverError(err)
		}
		return v1.PlayerObserver{ControlScope: target, Configuration: result.Configuration, Replayed: result.Replayed}, nil
	}
	result, err := configuration.ConfigurePlayerObserver(ctx, request.Entity, request.ExpectedRevision, request.Override)
	if err != nil {
		return v1.PlayerObserver{}, playerObserverError(err)
	}
	return v1.PlayerObserver{ControlScope: target, Configuration: result}, nil
}

func (b *Backend) Trace(ctx context.Context, query v1.TraceQuery) (v1.TraceReport, error) {
	if !b.observerTraces.ManagementTracesEnabled() {
		return v1.TraceReport{}, v1.ErrUnsupported
	}
	return traceread.Read(ctx, b.observerTraces, query, traceread.Source{
		ID: "local", Role: "runtime", World: b.world.ID(), Space: b.playerObserver.Space, Generation: b.instance,
	})
}

func playerObserverError(err error) error {
	switch {
	case errors.Is(err, profile.ErrInput):
		return v1.ErrBadQuery
	case errors.Is(err, profile.ErrDenied):
		return v1.ErrForbidden
	case errors.Is(err, profile.ErrConflict):
		return v1.ErrConflict
	case errors.Is(err, profile.ErrCapacity):
		return v1.ErrBudget
	default:
		return normalize(err)
	}
}

func (b *Backend) PlayerObserverDensity(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID) (v1.PlayerObserverDensity, error) {
	return b.playerObserverDensity(ctx, worldID, spaceID, nil)
}

func (b *Backend) PlayerObserverDensityInRegion(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID, region foundation.Bounds) (v1.PlayerObserverDensity, error) {
	return b.playerObserverDensity(ctx, worldID, spaceID, &region)
}

func (b *Backend) playerObserverDensity(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID, region *foundation.Bounds) (v1.PlayerObserverDensity, error) {
	space, err := b.space(worldID, spaceID)
	if err != nil {
		return v1.PlayerObserverDensity{}, err
	}
	reader, supported := b.playerObserver.Inspection.(profile.PlayerObserverCenterReader)
	if !supported || b.playerObserver.Space != spaceID {
		return v1.PlayerObserverDensity{}, v1.ErrUnsupported
	}
	samples, err := reader.PlayerObserverCenters(ctx)
	if err != nil {
		return v1.PlayerObserverDensity{}, err
	}
	centers := make([]world.ObserverLocation, len(samples.Centers))
	for i, center := range samples.Centers {
		centers[i] = world.ObserverLocation{Center: center.Position, SampledAt: center.At, Enabled: true}
	}
	centers, selection := debugobs.RegionLocations(centers, region)
	density, err := space.LocateObserverSamples(ctx, centers)
	if err != nil {
		return v1.PlayerObserverDensity{}, normalize(err)
	}
	return debugobs.PlayerDensityResult(v1.ControlScope{InstanceID: b.instance, WorldID: worldID, SpaceID: spaceID},
		samples.Open, density, selection)
}
