package mmo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
)

// PlayerObservationFrame is one authorized sample and its membership changes.
// The revision identifies the actual configuration used by this sample.
type PlayerObservationFrame struct {
	Visible       []entity.View
	Entered, Left []foundation.EntityID
	Configuration profile.PlayerAOIConfiguration
	Geometry      profile.PlayerObservationGeometry
	Sequence      uint64
	SampledAt     time.Time
	Reset         bool
	Duration      time.Duration
}

// PlayerObservation retains the hysteresis baseline for one joined player.
// The owner closes it when its observation session ends.
type PlayerObservation struct {
	game    *Game
	entity  foundation.EntityID
	ref     string
	journal *runtimeevents.Journal

	mu       sync.Mutex
	closed   bool
	sequence uint64
	revision uint64
	visible  map[foundation.EntityID]struct{}
	scratch  map[foundation.EntityID]struct{}
	last     profile.PlayerObserverSample
}

// OpenPlayerObservation creates a bounded projection for a joined player. The
// optional journal must belong to this player's Runtime Space.
func (g *Game) OpenPlayerObservation(ctx context.Context, id foundation.EntityID, journal *runtimeevents.Journal) (*PlayerObservation, error) {
	if g.config.AOIMaxEntities <= 0 {
		return nil, profile.ErrCapacity
	}
	if _, err := g.InspectPlayerObserver(ctx, id); err != nil {
		return nil, err
	}
	var ref [16]byte
	if _, err := rand.Read(ref[:]); err != nil {
		return nil, err
	}
	observation := &PlayerObservation{game: g, entity: id, ref: hex.EncodeToString(ref[:]), journal: journal}
	g.registerPlayerObservation(observation)
	return observation, nil
}

func (o *PlayerObservation) Capture(ctx context.Context) (PlayerObservationFrame, error) {
	return o.capture(ctx, false)
}

// Resync returns a full authorized baseline and preserves Runtime hysteresis.
func (o *PlayerObservation) Resync(ctx context.Context) (PlayerObservationFrame, error) {
	return o.capture(ctx, true)
}

func (o *PlayerObservation) capture(ctx context.Context, reset bool) (PlayerObservationFrame, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return PlayerObservationFrame{}, profile.ErrConflict
	}
	started := time.Now()
	views, configuration, geometry, exclusions, err := o.game.ObserveProjectionWithExclusions(ctx, o.entity, o.visible, nil)
	if err != nil {
		return PlayerObservationFrame{}, err
	}
	if err := ctx.Err(); err != nil {
		return PlayerObservationFrame{}, err
	}
	if o.scratch == nil {
		o.scratch = make(map[foundation.EntityID]struct{}, len(views))
	}
	clear(o.scratch)
	o.sequence++
	o.revision = configuration.Revision
	frame := PlayerObservationFrame{Visible: views, Configuration: configuration, Sequence: o.sequence,
		Geometry: geometry, SampledAt: time.Now().UTC(), Reset: reset}
	trace, span := telemetry.TraceIdentifiers(ctx)
	event := runtimeevents.Event{At: frame.SampledAt, PlayerObserver: true, ObserverEntity: o.entity,
		ObserverRef: o.ref, ObserverSequence: o.sequence, ObservationRevision: o.revision, TraceID: trace, SpanID: span}
	if o.sequence == 1 {
		o.publish(event, runtimeevents.ObserverCreated, o.entity, 0)
	}
	if reset {
		event.ObserverReset = true
		o.publish(event, runtimeevents.ObserverResynced, o.entity, 0)
	}
	for _, view := range views {
		o.scratch[view.ID] = struct{}{}
		if _, known := o.visible[view.ID]; reset || !known {
			frame.Entered = append(frame.Entered, view.ID)
			if !reset {
				o.publish(event, runtimeevents.AOIEntered, view.ID, view.Version)
			}
		}
	}
	if !reset {
		for id := range o.visible {
			if _, known := o.scratch[id]; !known {
				frame.Left = append(frame.Left, id)
			}
		}
		slices.Sort(frame.Left)
		for _, id := range frame.Left {
			o.publish(event, runtimeevents.AOILeft, id, 0)
		}
	}
	o.visible, o.scratch = o.scratch, o.visible
	frame.Duration = time.Since(started)
	entered := len(frame.Entered)
	if reset {
		// A resync publishes a fresh baseline, not an enter transition.
		entered = 0
	}
	sample := profile.PlayerObserverSample{ProjectionID: o.ref, Sequence: frame.Sequence, Revision: frame.Configuration.Revision,
		SampledAt: frame.SampledAt, Duration: frame.Duration, Geometry: frame.Geometry, Exclusions: exclusions, Entered: entered, Left: len(frame.Left), Reset: reset}
	sample.RecordTransitionFrom(o.last)
	o.last = sample
	return frame, nil
}

// PlayerObserverSample copies the last captured membership without sampling the
// world or advancing this projection. Contention leaves diagnostics unavailable.
func (o *PlayerObservation) PlayerObserverSample(ctx context.Context, entity foundation.EntityID) (profile.PlayerObserverSample, bool) {
	if entity != o.entity || ctx.Err() != nil || !o.mu.TryLock() {
		return profile.PlayerObserverSample{}, false
	}
	if o.closed || o.last.Sequence == 0 || len(o.visible) > profile.MaxPlayerObserverMembership {
		o.mu.Unlock()
		return profile.PlayerObserverSample{}, false
	}
	sample := o.last
	sample.Visible = make([]foundation.EntityID, 0, len(o.visible))
	for id := range o.visible {
		sample.Visible = append(sample.Visible, id)
	}
	o.mu.Unlock()
	slices.Sort(sample.Visible)
	return sample, true
}

func (o *PlayerObservation) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	o.closed = true
	o.game.unregisterPlayerObservation(o)
	o.visible, o.scratch = nil, nil
	if o.sequence != 0 {
		o.publish(runtimeevents.Event{At: time.Now().UTC(), PlayerObserver: true, ObserverEntity: o.entity,
			ObserverRef: o.ref, ObserverSequence: o.sequence, ObservationRevision: o.revision}, runtimeevents.ObserverClosed, o.entity, 0)
	}
}

func (o *PlayerObservation) publish(event runtimeevents.Event, kind string, id foundation.EntityID, version foundation.Version) {
	if o.journal != nil {
		event.Type, event.Entity, event.ViewVersion = kind, id, version
		o.journal.Publish(event)
	}
}
