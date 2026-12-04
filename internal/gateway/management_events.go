package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"distributed_world_engine/engine/foundation"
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

func (g *Gateway) playerObservationEvent(ctx context.Context, observer foundation.EntityID, sessionDigest [sha256.Size]byte) runtimeevents.Event {
	// Domain separation prevents the displayed reference from being usable by
	// the credential lookup, whose input is a token-derived digest.
	id := sha256.Sum256(append([]byte("worldfabric/observer-event/"), sessionDigest[:]...))
	trace, span := telemetry.TraceIdentifiers(ctx)
	return runtimeevents.Event{At: g.now().UTC(), ObserverEntity: observer, ObserverRef: hex.EncodeToString(id[:16]),
		TraceID: trace, SpanID: span}
}

// recordObservation runs after a successful commit of the actual authorized
// projection. This stream describes Gateway state, independent of client ACKs.
func (g *Gateway) recordObservation(ctx context.Context, observer foundation.EntityID, sessionDigest [sha256.Size]byte,
	previous map[foundation.EntityID]struct{}, current map[foundation.EntityID]foundation.Version, first, reset bool,
) {
	event := g.playerObservationEvent(ctx, observer, sessionDigest)
	if first {
		created := event
		created.Type, created.Entity, created.Reason = runtimeevents.ObserverCreated, observer, "first_projection"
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
		enter := event
		enter.Type, enter.Entity, enter.ViewVersion = runtimeevents.AOIEntered, target, version
		g.observationEvents.Publish(enter)
	}
	for target := range previous {
		if _, visible := current[target]; visible {
			continue
		}
		leave := event
		leave.Type, leave.Entity = runtimeevents.AOILeft, target
		g.observationEvents.Publish(leave)
	}
}
