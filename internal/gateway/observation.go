package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
)

type observationMetadata struct {
	revision   uint64
	geometry   profile.PlayerObservationGeometry
	exclusions profile.PlayerObservationExclusions
}

func (g *Gateway) observeSession(ctx context.Context, player *session, previous map[foundation.EntityID]struct{}) ([]entity.View, observationMetadata, error) {
	var observer *profile.Observer
	if g.observationGame != nil {
		if player.observer.ID == "" {
			var nonce [16]byte
			if _, err := rand.Read(nonce[:]); err != nil {
				return nil, observationMetadata{}, err
			}
			player.observer.ID = hex.EncodeToString(nonce[:])
		}
		// Reserve the final serial for release.
		if player.observer.Serial >= math.MaxUint64-1 {
			return nil, observationMetadata{}, profile.ErrCapacity
		}
		player.observer.Serial++
		player.observer.LastRead = profile.ObserverReadDiagnostics{}
		observer = &player.observer
	}
	if g.observationEvents != nil {
		if detailed, ok := g.game.(profile.PlayerObserverExclusionProjection); ok {
			if observer != nil {
				observer.MeasureReads = true
			}
			views, config, geometry, exclusions, err := detailed.ObserveProjectionWithExclusions(ctx, player.entity, previous, observer)
			return views, observationMetadata{revision: config.Revision, geometry: geometry, exclusions: exclusions}, err
		}
		if geometric, ok := g.game.(profile.PlayerObserverGeometryProjection); ok {
			if observer != nil {
				observer.MeasureReads = true
			}
			views, config, geometry, err := geometric.ObserveProjection(ctx, player.entity, previous, observer)
			return views, observationMetadata{revision: config.Revision, geometry: geometry}, err
		}
		if configured, ok := g.game.(profile.PlayerObserverProjection); ok {
			if observer != nil {
				observer.MeasureReads = true
				views, config, err := configured.ObserveSessionWithConfiguration(ctx, player.entity, previous, observer)
				return views, observationMetadata{revision: config.Revision}, err
			}
			views, config, err := configured.ObserveWithConfiguration(ctx, player.entity, previous)
			return views, observationMetadata{revision: config.Revision}, err
		}
	}
	if observer != nil {
		observer.MeasureReads = false
		views, err := g.observationGame.ObserveSession(ctx, player.entity, previous, observer)
		return views, observationMetadata{}, err
	}
	views, err := g.game.Observe(ctx, player.entity, previous)
	return views, observationMetadata{}, err
}

// releaseObservation closes the committed Gateway projection once. Regional
// holds are released through the game and may outlive a failed release attempt.
func (g *Gateway) releaseObservation(ctx context.Context, player *session, reason string) {
	sampled := player.stream.positionSeq
	revision := player.projection.Revision
	player.stream = replicaStream{}
	player.projection = profile.PlayerObserverSample{}
	if sampled != 0 && g.observationEvents != nil {
		event := g.playerObservationEvent(ctx, player, sampled, revision)
		event.Type, event.Entity, event.Reason = runtimeevents.ObserverClosed, player.entity, reason
		g.observationEvents.Publish(event)
	}
	if g.observationGame != nil && player.observer.ID != "" {
		player.observer.Serial++
		g.observationGame.ReleaseObservation(ctx, &player.observer)
		player.observer = profile.Observer{}
	}
}
