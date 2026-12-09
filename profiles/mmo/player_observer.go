package mmo

import (
	"context"
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
)

const (
	overrideRadius uint8 = 1 << iota
	overrideHysteresis
	overrideMaxEntities
)

type playerAOIState struct {
	settings profile.PlayerAOISettings
	revision uint64
	fields   uint8
}

// The player mutex guards the most recent tagged outcome. Its matching
// request must describe the same effective fields at the original revision.
type playerAOIReceipt struct {
	id       string
	expected uint64
}

func (c Config) defaultPlayerAOI() profile.PlayerAOISettings {
	return profile.PlayerAOISettings{Radius: c.AOIRadius, Hysteresis: c.AOIHysteresis, MaxEntities: c.AOIMaxEntities}
}

func fitsPlayerAOILimits(settings profile.PlayerAOISettings, limits profile.PlayerAOILimits) bool {
	outer := settings.Radius + settings.Hysteresis
	return validMeasure(settings.Radius) && settings.Radius > 0 && validMeasure(settings.Hysteresis) &&
		validMeasure(outer) && outer <= limits.MaxOuterRadius && settings.MaxEntities > 0 && settings.MaxEntities <= limits.MaxEntities
}

func (g *Game) playerAOI(p *player) playerAOIState {
	if g.config.PlayerAOILimits != nil {
		if state := p.aoi.Load(); state != nil {
			return *state
		}
	}
	return playerAOIState{settings: g.config.defaultPlayerAOI(), revision: 1}
}

func (g *Game) describePlayerAOI(id foundation.EntityID, state playerAOIState) profile.PlayerAOIConfiguration {
	response := profile.PlayerAOIConfiguration{Entity: id, Revision: state.revision,
		Defaults: g.config.defaultPlayerAOI(), Effective: state.settings,
		VisibilityPolicy: "profile-authorized", SamplingMode: profile.PlayerObserverOnRequest}
	if state.fields&overrideRadius != 0 {
		response.Override.Radius = &state.settings.Radius
	}
	if state.fields&overrideHysteresis != 0 {
		response.Override.Hysteresis = &state.settings.Hysteresis
	}
	if state.fields&overrideMaxEntities != 0 {
		response.Override.MaxEntities = &state.settings.MaxEntities
	}
	if g.config.PlayerAOILimits != nil {
		limits := *g.config.PlayerAOILimits
		response.Limits = &limits
	}
	return response
}

func (g *Game) InspectPlayerObserver(ctx context.Context, id foundation.EntityID) (profile.PlayerAOIConfiguration, error) {
	if err := ctx.Err(); err != nil {
		return profile.PlayerAOIConfiguration{}, err
	}
	p := g.player(id)
	if p == nil {
		return profile.PlayerAOIConfiguration{}, entity.ErrNotFound
	}
	// The player can be despawned by the Runtime before the Profile leaves.
	if _, err := g.playerView(ctx, id); err != nil {
		return profile.PlayerAOIConfiguration{}, err
	}
	return g.describePlayerAOI(id, g.playerAOI(p)), nil
}

func (g *Game) PlayerObserverControlEnabled() bool { return g.config.PlayerAOILimits != nil }

func (g *Game) PlayerObserverEventsEnabled() bool {
	recorder, ok := g.runtime.(profile.PlayerObserverConfigurationRecorder)
	return g.config.AOIMaxEntities > 0 && ok && recorder.PlayerObserverEventsEnabled()
}

func (g *Game) recordPlayerObserverConfiguration(event profile.PlayerObserverConfigurationEvent) {
	if recorder, ok := g.runtime.(profile.PlayerObserverConfigurationRecorder); ok && recorder.PlayerObserverEventsEnabled() {
		recorder.RecordPlayerObserverConfiguration(event)
	}
}

func (g *Game) ConfigurePlayerObserver(ctx context.Context, id foundation.EntityID, expected uint64, override profile.PlayerAOIOverride) (profile.PlayerAOIConfiguration, error) {
	return g.ConfigurePlayerObserverAndRecord(ctx, id, expected, override, nil)
}

func (g *Game) ConfigurePlayerObserverAndRecord(ctx context.Context, id foundation.EntityID, expected uint64, override profile.PlayerAOIOverride,
	record func(profile.PlayerObserverConfigurationEvent),
) (profile.PlayerAOIConfiguration, error) {
	result, err := g.ConfigurePlayerObserverRequest(ctx, profile.PlayerObserverConfigurationRequest{
		Entity: id, ExpectedRevision: expected, Override: override,
	}, record)
	return result.Configuration, err
}

func (g *Game) ConfigurePlayerObserverRequest(ctx context.Context, request profile.PlayerObserverConfigurationRequest,
	record func(profile.PlayerObserverConfigurationEvent),
) (_ profile.PlayerObserverConfigurationResult, failure error) {
	id, expected, override := request.Entity, request.ExpectedRevision, request.Override
	ctx, finish := telemetry.StartEntityWorkerSpan(ctx, "mmo.observer.configure", uint64(id))
	defer func() { finish(failure) }()
	if err := ctx.Err(); err != nil {
		return profile.PlayerObserverConfigurationResult{}, err
	}
	limits := g.config.PlayerAOILimits
	if limits == nil {
		return profile.PlayerObserverConfigurationResult{}, profile.ErrDenied
	}
	if expected == 0 || !request.HasValidRequestID() {
		return profile.PlayerObserverConfigurationResult{}, profile.ErrInput
	}
	p := g.player(id)
	if p == nil {
		return profile.PlayerObserverConfigurationResult{}, entity.ErrNotFound
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return profile.PlayerObserverConfigurationResult{}, err
	}
	if p.left {
		return profile.PlayerObserverConfigurationResult{}, entity.ErrNotFound
	}
	current := g.playerAOI(p)
	if _, err := g.playerView(ctx, id); err != nil {
		return profile.PlayerObserverConfigurationResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return profile.PlayerObserverConfigurationResult{}, err
	}
	traceID, spanID := telemetry.TraceIdentifiers(ctx)
	emit := func(event profile.PlayerObserverConfigurationEvent) {
		event.OperationID = runtimeevents.NewObserverOperationID()
		g.recordPlayerObserverConfiguration(event)
		if record != nil {
			record(event)
		}
	}
	reject := func(reason string, failure error) (profile.PlayerObserverConfigurationResult, error) {
		g.playerAOIRejections.Add(1)
		emit(profile.PlayerObserverConfigurationEvent{
			Entity: id, Revision: current.revision, Rejection: reason, TraceID: traceID, SpanID: spanID,
		})
		return profile.PlayerObserverConfigurationResult{}, failure
	}
	next := playerAOIState{settings: g.config.defaultPlayerAOI(), revision: current.revision}
	if override.Radius != nil {
		next.settings.Radius = *override.Radius
		next.fields |= overrideRadius
	}
	if override.Hysteresis != nil {
		next.settings.Hysteresis = *override.Hysteresis
		next.fields |= overrideHysteresis
	}
	if override.MaxEntities != nil {
		next.settings.MaxEntities = *override.MaxEntities
		next.fields |= overrideMaxEntities
	}
	if receipt := p.aoiRequest; request.RequestID != "" && receipt != nil && request.RequestID == receipt.id {
		if receipt.expected != expected || next != current {
			return reject("request_conflict", profile.ErrConflict)
		}
		return profile.PlayerObserverConfigurationResult{Configuration: g.describePlayerAOI(id, current), Replayed: true}, nil
	}
	if expected != current.revision {
		return reject("revision_conflict", profile.ErrConflict)
	}
	if !fitsPlayerAOILimits(next.settings, *limits) {
		return reject("configuration_out_of_policy", profile.ErrInput)
	}
	if next == current {
		if request.RequestID != "" {
			p.aoiRequest = &playerAOIReceipt{id: request.RequestID, expected: expected}
		}
		return profile.PlayerObserverConfigurationResult{Configuration: g.describePlayerAOI(id, current)}, nil
	}
	if next.revision == math.MaxUint64 {
		return reject("revision_exhausted", profile.ErrCapacity)
	}
	next.revision++
	p.aoi.Store(&next)
	p.aoiRequest = nil
	if request.RequestID != "" {
		p.aoiRequest = &playerAOIReceipt{id: request.RequestID, expected: expected}
	}
	g.playerAOIUpdates.Add(1)
	previous, effective := g.describePlayerAOI(id, current), g.describePlayerAOI(id, next)
	emit(profile.PlayerObserverConfigurationEvent{
		Entity: id, Revision: next.revision, Previous: &previous, Current: effective, TraceID: traceID, SpanID: spanID,
	})
	return profile.PlayerObserverConfigurationResult{Configuration: effective}, nil
}

func (g *Game) PlayerObserverConfigurationCounts() (updates, rejections uint64, available bool) {
	return g.playerAOIUpdates.Load(), g.playerAOIRejections.Load(), g.PlayerObserverControlEnabled()
}

var _ profile.PlayerObserverConfigurationControl = (*Game)(nil)
var _ profile.RetriablePlayerObserverControl = (*Game)(nil)
