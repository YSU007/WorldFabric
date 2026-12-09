package profile

import (
	"time"

	"distributed_world_engine/internal/runtimeevents"
)

func (r *Local) PlayerObserverEventsEnabled() bool {
	return r.space.LifecycleJournal() != nil
}

func (r *Local) RecordPlayerObserverConfiguration(change PlayerObserverConfigurationEvent) {
	journal := r.space.LifecycleJournal()
	if journal == nil {
		return
	}
	journal.Publish(change.RuntimeEvent(time.Now().UTC()))
}

// RuntimeEvent maps the Profile's actual decision to the shared event envelope.
func (change PlayerObserverConfigurationEvent) RuntimeEvent(at time.Time) runtimeevents.Event {
	event := runtimeevents.Event{
		Type: runtimeevents.ObserverConfigurationRejected, Entity: change.Entity,
		At: at, PlayerObserver: true, ObserverEntity: change.Entity,
		ObservationRevision: change.Revision, Reason: change.Rejection, TraceID: change.TraceID, SpanID: change.SpanID, ObserverOperationID: change.OperationID,
	}
	if previous := change.Previous; previous != nil {
		event.Type = runtimeevents.ObserverConfigurationChanged
		event.ObserverConfiguration = &runtimeevents.ObserverConfigurationTransition{
			Previous:             eventPlayerConfiguration(previous.Effective),
			Effective:            eventPlayerConfiguration(change.Current.Effective),
			PreviouslyOverridden: playerObserverOverridden(previous.Override),
			Overridden:           playerObserverOverridden(change.Current.Override),
		}
	}
	return event
}

func eventPlayerConfiguration(settings PlayerAOISettings) runtimeevents.ObserverConfiguration {
	return runtimeevents.ObserverConfiguration{
		Shape: "circle", Radius: settings.Radius, Hysteresis: settings.Hysteresis,
		MaxEntities: settings.MaxEntities, Enabled: true,
	}
}

func playerObserverOverridden(override PlayerAOIOverride) bool {
	return override.Radius != nil || override.Hysteresis != nil || override.MaxEntities != nil
}

var _ PlayerObserverConfigurationRecorder = (*Local)(nil)
