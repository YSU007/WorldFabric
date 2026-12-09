package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/ctxlock"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
)

func (g *Gateway) HasMeshIngress() bool {
	return g.config.MeshScope.World != ""
}

func (g *Gateway) HasObservationEvents() bool {
	return g.observationEvents != nil
}

func (g *Gateway) InspectObservationEvents(after runtimeevents.Cursor, limit int, filter runtimeevents.Filter) runtimeevents.Page {
	if g.observationEvents == nil {
		return runtimeevents.Page{}
	}
	return g.observationEvents.Read(after, limit, filter)
}

func observerReference(sessionDigest [sha256.Size]byte) string {
	// Domain separation prevents the displayed reference from being usable by
	// the credential lookup, whose input is a token-derived digest.
	id := sha256.Sum256(append([]byte("worldfabric/observer-event/"), sessionDigest[:]...))
	return hex.EncodeToString(id[:16])
}

func (g *Gateway) playerObservationEvent(ctx context.Context, player *session, sequence, revision uint64) runtimeevents.Event {
	trace, span := telemetry.TraceIdentifiers(ctx)
	return runtimeevents.Event{At: g.now().UTC(), ObserverEntity: player.entity, ObserverRef: player.observerRef,
		GatewayObserver: true, ObserverSequence: sequence, ObservationRevision: revision, TraceID: trace, SpanID: span}
}

// recordObservation runs after a successful commit of the actual authorized
// projection. This stream describes Gateway state, independent of client ACKs.
func (g *Gateway) recordObservation(ctx context.Context, player *session,
	previous map[foundation.EntityID]struct{}, first, reset bool, metadata observationMetadata, duration time.Duration, payloadBytes uint64,
) {
	current, sequence := player.stream.seen, player.stream.positionSeq
	event := g.playerObservationEvent(ctx, player, sequence, metadata.revision)
	event.ObservationWorker = player.observer.LastRead.Worker
	entered, left := 0, 0
	if first {
		created := event
		created.Type, created.Entity, created.Reason = runtimeevents.ObserverCreated, player.entity, "first_projection"
		g.observationEvents.Publish(created)
	}
	if reset {
		resetEvent := event
		resetEvent.Type, resetEvent.ObserverReset = runtimeevents.ObserverResynced, true
		g.observationEvents.Publish(resetEvent)
	}
	for target, version := range current {
		if _, seen := previous[target]; seen {
			continue
		}
		entered++
		enter := event
		enter.Type, enter.Entity, enter.ViewVersion = runtimeevents.AOIEntered, target, version
		g.observationEvents.Publish(enter)
	}
	for target := range previous {
		if _, visible := current[target]; visible {
			continue
		}
		left++
		leave := event
		leave.Type, leave.Entity = runtimeevents.AOILeft, target
		g.observationEvents.Publish(leave)
	}
	if metadata.revision == 0 {
		return
	}
	if reset {
		entered, left = 0, 0
	}
	workerRead := player.observer.LastRead
	workerRead.BoundaryMembers = slices.DeleteFunc(slices.Clone(workerRead.BoundaryMembers), func(id foundation.EntityID) bool {
		_, visible := current[id]
		return !visible
	})
	sample := profile.PlayerObserverSample{
		ProjectionID: event.ObserverRef, Revision: metadata.revision, Sequence: sequence, SampledAt: event.At,
		Duration: duration, PayloadBytes: payloadBytes, WorkerRead: workerRead, Geometry: metadata.geometry, Exclusions: metadata.exclusions, Entered: entered, Left: left, Reset: reset,
	}
	sample.RecordTransitionFrom(player.projection)
	player.projection = sample
}

// PlayerObserverInspector returns the actual Profile inspection capability.
// The Management listener owns authorization and World/Space routing.
func (g *Gateway) PlayerObserverInspector() profile.PlayerObserverInspection {
	inspector, _ := g.game.(profile.PlayerObserverInspection)
	return inspector
}

func (g *Gateway) playerObserverControl() profile.PlayerObserverConfigurationControl {
	control, ok := g.game.(profile.PlayerObserverConfigurationControl)
	if !ok || !control.PlayerObserverControlEnabled() || g.observationEvents == nil {
		return nil
	}
	return control
}

func (g *Gateway) HasPlayerObserverControl() bool {
	return g.playerObserverControl() != nil
}

func (g *Gateway) SupportsPlayerObserverRetries() bool {
	_, ok := g.playerObserverControl().(profile.RetriablePlayerObserverControl)
	return ok
}

func (g *Gateway) ConfigurePlayerObserver(ctx context.Context, request profile.PlayerObserverConfigurationRequest) (profile.PlayerObserverConfigurationResult, error) {
	control := g.playerObserverControl()
	if control == nil {
		return profile.PlayerObserverConfigurationResult{}, profile.ErrDenied
	}
	if err := ctx.Err(); err != nil {
		return profile.PlayerObserverConfigurationResult{}, err
	}
	g.mu.RLock()
	player := g.observers[request.Entity]
	g.mu.RUnlock()
	if player == nil || player.expiring.Load() {
		return profile.PlayerObserverConfigurationResult{}, entity.ErrNotFound
	}
	// The Profile serializes configuration with leave and resolves concurrent
	// writes by revision. The session projection remains independently readable.
	record := func(change profile.PlayerObserverConfigurationEvent) {
		event := change.RuntimeEvent(g.now().UTC())
		event.GatewayObserver, event.ObserverRef = true, player.observerRef
		g.observationEvents.Publish(event)
	}
	if request.RequestID != "" {
		retriable, ok := control.(profile.RetriablePlayerObserverControl)
		if !ok {
			return profile.PlayerObserverConfigurationResult{}, profile.ErrConfigurationRetryUnsupported
		}
		return retriable.ConfigurePlayerObserverRequest(ctx, request, record)
	}
	configuration, err := control.ConfigurePlayerObserverAndRecord(ctx, request.Entity, request.ExpectedRevision, request.Override, record)
	return profile.PlayerObserverConfigurationResult{Configuration: configuration}, err
}

func (g *Gateway) HasPlayerObserverSamples() bool {
	_, supported := g.game.(profile.PlayerObserverProjection)
	return supported && g.observationEvents != nil
}

// PlayerObserverSample copies an already committed projection. It does not
// take the session gate from a pending game request or read a new sample.
func (g *Gateway) PlayerObserverSample(ctx context.Context, id foundation.EntityID) (profile.PlayerObserverSample, bool) {
	if ctx.Err() != nil {
		return profile.PlayerObserverSample{}, false
	}
	g.mu.RLock()
	player := g.observers[id]
	g.mu.RUnlock()
	if player == nil || player.expiring.Load() {
		return profile.PlayerObserverSample{}, false
	}
	select {
	case player.gate <- struct{}{}:
	default:
		return profile.PlayerObserverSample{}, false
	}
	sample := player.projection
	sample.WorkerRead.BoundaryMembers = slices.Clone(sample.WorkerRead.BoundaryMembers)
	if player.expiring.Load() || sample.Sequence == 0 || len(player.stream.seen) > profile.MaxPlayerObserverMembership ||
		sample.Left > profile.MaxPlayerObserverMembership {
		<-player.gate
		return profile.PlayerObserverSample{}, false
	}
	sample.Visible = make([]foundation.EntityID, 0, len(player.stream.seen))
	for entity := range player.stream.seen {
		sample.Visible = append(sample.Visible, entity)
	}
	<-player.gate
	slices.Sort(sample.Visible)
	return sample, ctx.Err() == nil
}

func (g *Gateway) registerObserverLocked(player *session) {
	g.observers[player.entity] = player
	if g.observerCenters != nil && (g.observerCenters[player.entity] != nil || len(g.observerCenters) < profile.MaxPlayerObserverCenters) {
		g.observerCenters[player.entity] = player
	}
}

// PlayerObserverCenters reads bounded committed geometry from sessions on this Gateway.
func (g *Gateway) PlayerObserverCenters(ctx context.Context) (profile.PlayerObserverCenters, error) {
	if !g.HasPlayerObserverSamples() {
		return profile.PlayerObserverCenters{}, profile.ErrDenied
	}
	if err := ctxlock.RLock(ctx, &g.mu); err != nil {
		return profile.PlayerObserverCenters{}, err
	}
	out := profile.PlayerObserverCenters{Open: uint64(len(g.observers))}
	players := make([]*session, 0, len(g.observerCenters))
	for _, player := range g.observerCenters {
		players = append(players, player)
	}
	g.mu.RUnlock()

	out.Centers = make([]profile.PlayerObserverCenter, 0, len(players))
	for _, player := range players {
		if err := ctx.Err(); err != nil {
			return profile.PlayerObserverCenters{}, err
		}
		select {
		case player.gate <- struct{}{}:
		default:
			continue
		}
		sample := player.projection
		ready := !player.expiring.Load() && sample.Sequence != 0 && sample.Geometry.Valid()
		<-player.gate
		if ready {
			out.Centers = append(out.Centers, profile.PlayerObserverCenter{Position: sample.Geometry.Center, At: sample.SampledAt})
		}
	}
	return out, ctx.Err()
}
