package studio

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/sandbox"
)

type livePlayerObserver struct {
	v1.Backend
	world    *sandbox.LiveWorld
	instance string
}

func (s *Server) liveWorldForBackend(source v1.Backend) *sandbox.LiveWorld {
	cluster, ok := source.(*Cluster)
	if !ok || !s.liveWorldEnabled() {
		return nil
	}
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	if run := s.liveWorld.run; run != nil && run.source == cluster {
		return run.world
	}
	return nil
}

func withLivePlayerObserverCapabilities(caps v1.Capabilities, writable bool, events []foundation.NodeID) v1.Capabilities {
	caps.Queries = append(slices.Clone(caps.Queries), v1.PlayerObserverQuery, v1.PlayerObserverMembershipQuery, v1.PlayerObserverEventQuery)
	if writable {
		caps.Control = append(slices.Clone(caps.Control), v1.PlayerObserverControlAction)
	}
	caps.Spaces = slices.Clone(caps.Spaces)
	for i := range caps.Spaces {
		caps.Spaces[i].PlayerObservers = true
		caps.Spaces[i].PlayerObserverEventSources = events
	}
	return caps
}

func (b livePlayerObserver) PlayerObserver(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID,
) (v1.PlayerObserver, error) {
	if !b.world.MatchesWorld(world, space) {
		return v1.PlayerObserver{}, v1.ErrNotFound
	}
	if report, found, err := b.world.GatewayPlayerObserver(ctx, id); found {
		if err != nil {
			return v1.PlayerObserver{}, err
		}
		report.ControlScope = v1.ControlScope{InstanceID: b.instance, WorldID: world, SpaceID: space}
		return report, nil
	}
	config, sample, err := b.world.PlayerObservation(ctx, id)
	if err != nil {
		return v1.PlayerObserver{}, livePlayerObserverError(err)
	}
	return v1.PlayerObserver{ControlScope: v1.ControlScope{InstanceID: b.instance, WorldID: world, SpaceID: space},
		Configuration: config, Membership: v1.PlayerObserverMembershipFromSample(sample)}, nil
}

func (b livePlayerObserver) PlayerObserverControlEnabled() bool {
	return b.world.ServerPlayerObserverCount() > 0
}

func (b livePlayerObserver) ManagePlayerObserver(ctx context.Context, target v1.ControlScope, command v1.PlayerObserverCommand) (v1.PlayerObserver, error) {
	if target.InstanceID != b.instance || !b.world.MatchesWorld(target.WorldID, target.SpaceID) {
		return v1.PlayerObserver{}, v1.ErrNotFound
	}
	if err := command.Validate(); err != nil {
		return v1.PlayerObserver{}, err
	}
	result, err := b.world.ConfigurePlayerObservation(ctx, command.ConfigurationRequest())
	if err != nil {
		return v1.PlayerObserver{}, livePlayerObserverError(err)
	}
	return v1.PlayerObserver{ControlScope: target, Configuration: result.Configuration, Replayed: result.Replayed}, nil
}

func livePlayerObserverError(err error) error {
	switch {
	case errors.Is(err, entity.ErrNotFound):
		return v1.ErrNotFound
	case errors.Is(err, profile.ErrInput):
		return v1.ErrBadQuery
	case errors.Is(err, profile.ErrConflict):
		return v1.ErrConflict
	case errors.Is(err, profile.ErrDenied):
		return v1.ErrForbidden
	case errors.Is(err, profile.ErrCapacity):
		return v1.ErrBudget
	case errors.Is(err, profile.ErrConfigurationRetryUnsupported):
		return v1.ErrUnsupported
	default:
		return err
	}
}

func (b livePlayerObserver) Events(ctx context.Context, query v1.EventQuery) (v1.EventPage, error) {
	return b.world.PlayerObserverEvents(ctx, query, b.instance)
}
