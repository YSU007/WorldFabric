package profile

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/ctxlock"
	"distributed_world_engine/internal/runtimeevents"
)

var ErrDebugAnchorMoved = errors.New("debug observation anchor moved during the runtime read")

// DebugObservationReader exposes only trusted public Runtime reads. A
// successful Query must return a complete result or an explicit error.
type DebugObservationReader interface {
	View(context.Context, foundation.EntityID) (entity.View, error)
	Query(context.Context, interest.Region) ([]entity.View, error)
}

// DebugProjection owns a single diagnostic cursor and its revisions. The
// host owns its authorization, lifetime and resource admission.
type DebugProjection struct {
	mu      sync.RWMutex
	reader  DebugObservationReader
	visible interest.Visibility
	maximum float64
	state   world.DebugObserverSnapshot
	tracker interest.Tracker
	closed  bool
	publish func(context.Context, runtimeevents.Event)
}

// NewDebugProjection is independent of game and session visibility. The
// caller supplies a trusted diagnostic policy and a maximum outer half-span.
func NewDebugProjection(ctx context.Context, reader DebugObservationReader, id uint64, anchor world.ObserverAnchor,
	defaults world.ObserverConfiguration, maximum float64, visible interest.Visibility, publish func(context.Context, runtimeevents.Event),
) (*DebugProjection, error) {
	if id == 0 || reader == nil || visible == nil || !(maximum > 0) || maximum > math.MaxFloat64/2 ||
		!anchor.Position.Valid() || anchor.Target != 0 && anchor.Position != (foundation.Vec2{}) {
		return nil, world.ErrObserverConfig
	}
	o := &DebugProjection{reader: reader, visible: visible, maximum: maximum, publish: publish,
		state: world.DebugObserverSnapshot{ID: id, Revision: 1, Anchor: anchor, Defaults: defaults, Effective: defaults}}
	if _, err := o.capture(ctx, defaults, false, false, true, ""); err != nil {
		return nil, err
	}
	return o, nil
}

func (o *DebugProjection) InspectContext(ctx context.Context) (world.DebugObserverSnapshot, error) {
	if err := ctxlock.RLock(ctx, &o.mu); err != nil {
		return world.DebugObserverSnapshot{}, err
	}
	defer o.mu.RUnlock()
	if o.closed {
		return world.DebugObserverSnapshot{}, world.ErrObserverClosed
	}
	return o.snapshot(), nil
}

// InspectLocation reads the retained diagnostic center without copying members.
func (o *DebugProjection) InspectLocation(ctx context.Context) (world.ObserverLocation, error) {
	if err := ctxlock.RLock(ctx, &o.mu); err != nil {
		return world.ObserverLocation{}, err
	}
	defer o.mu.RUnlock()
	if o.closed {
		return world.ObserverLocation{}, world.ErrObserverClosed
	}
	return world.ObserverLocation{Center: o.state.Center, Enabled: o.state.Effective.Enabled, SampledAt: o.state.SampledAt}, nil
}

func (o *DebugProjection) Configure(ctx context.Context, expected uint64, override *world.ObserverConfiguration) (world.DebugObservation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return world.DebugObservation{}, world.ErrObserverClosed
	}
	operationID := ""
	if o.publish != nil {
		operationID = runtimeevents.NewObserverOperationID()
	}
	if expected != o.state.Revision {
		o.record(ctx, runtimeevents.ObserverConfigurationRejected, "revision", nil, operationID)
		return world.DebugObservation{}, world.ErrObserverRevision
	}
	config := o.state.Defaults
	if override != nil {
		config = *override
	}
	result, err := o.capture(ctx, config, override != nil, false, false, operationID)
	if err != nil {
		reason := "sample"
		switch {
		case errors.Is(err, world.ErrObserverConfig):
			reason = "configuration"
		case errors.Is(err, ErrDebugAnchorMoved):
			reason = "anchor_moved"
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			reason = "cancelled"
		}
		o.record(ctx, runtimeevents.ObserverConfigurationRejected, reason, nil, operationID)
	}
	return result, err
}

func (o *DebugProjection) Sample(ctx context.Context, resync bool) (world.DebugObservation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return world.DebugObservation{}, world.ErrObserverClosed
	}
	return o.capture(ctx, o.state.Effective, o.state.Overridden, resync, false, "")
}

func (o *DebugProjection) CloseIfRevision(expected uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return world.ErrObserverClosed
	}
	if expected != o.state.Revision {
		return world.ErrObserverRevision
	}
	o.close()
	return nil
}

func (o *DebugProjection) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.close()
}

func (o *DebugProjection) close() {
	if o.closed {
		return
	}
	o.closed = true
	o.record(context.Background(), runtimeevents.ObserverClosed, "", nil, "")
	o.tracker = interest.Tracker{}
	o.state.Membership = nil
}

func (o *DebugProjection) snapshot() world.DebugObserverSnapshot {
	state := o.state
	state.Membership = slices.Clone(state.Membership)
	return state
}

func (o *DebugProjection) capture(ctx context.Context, config world.ObserverConfiguration, override, resync, created bool, operationID string) (world.DebugObservation, error) {
	started := time.Now()
	views, center, err := o.members(ctx, config)
	if err != nil {
		return world.DebugObservation{}, err
	}
	previous, previouslyOverridden := o.state.Effective, o.state.Overridden
	changed := config != previous || override != previouslyOverridden
	if changed {
		o.state.Revision++
	}
	reconciling := time.Now()
	o.state.ApplyMembership(views, center, config, override)
	frame := o.tracker.Diff(views, resync)
	o.state.MembershipReconciliation = time.Since(reconciling)
	o.state.SamplingDuration = time.Since(started)
	if o.publish != nil {
		switch {
		case created:
			o.record(ctx, runtimeevents.ObserverCreated, "", nil, "")
		case changed:
			o.record(ctx, runtimeevents.ObserverConfigurationChanged, "", &runtimeevents.ObserverConfigurationTransition{
				Previous: world.ObserverEventConfiguration(previous), Effective: world.ObserverEventConfiguration(config),
				PreviouslyOverridden: previouslyOverridden, Overridden: override,
			}, operationID)
			if previous.Enabled != config.Enabled {
				kind := runtimeevents.ObserverDisabled
				if config.Enabled {
					kind = runtimeevents.ObserverEnabled
				}
				o.record(ctx, kind, "", nil, operationID)
			}
		}
		if frame.Reset {
			o.record(ctx, runtimeevents.ObserverResynced, "", nil, "")
		}
		window := o.state.MembershipWindow
		if window.Entered != 0 || window.Left != 0 {
			o.publish(ctx, runtimeevents.Event{Type: runtimeevents.ObserverMembershipChanged, At: o.state.SampledAt,
				ObserverID: o.state.ID, ObserverEntity: o.state.Anchor.Target, ObservationRevision: o.state.Revision,
				ObserverEntered: window.Entered, ObserverLeft: window.Left, ObserverReset: frame.Reset, ObserverOperationID: operationID})
		}
		o.recordMembership(ctx, frame, operationID)
	}
	return world.DebugObservation{DebugObserverSnapshot: o.snapshot(), Frame: frame}, nil
}

func (o *DebugProjection) record(ctx context.Context, kind, reason string, transition *runtimeevents.ObserverConfigurationTransition, operationID string) {
	if o.publish == nil {
		return
	}
	o.publish(ctx, runtimeevents.Event{
		Type: kind, At: time.Now().UTC(), ObserverID: o.state.ID, ObserverEntity: o.state.Anchor.Target,
		ObservationRevision: o.state.Revision, Reason: reason, ObserverConfiguration: transition, ObserverReset: kind == runtimeevents.ObserverResynced, ObserverOperationID: operationID,
	})
}

func (o *DebugProjection) recordMembership(ctx context.Context, frame interest.Frame, operationID string) {
	for _, change := range frame.Changes {
		var kind string
		switch change.Kind {
		case interest.Enter:
			kind = runtimeevents.AOIEntered
		case interest.Leave:
			kind = runtimeevents.AOILeft
		default:
			continue
		}
		o.publish(ctx, runtimeevents.Event{
			Type: kind, At: o.state.SampledAt, ObserverID: o.state.ID, ObserverEntity: o.state.Anchor.Target,
			ObservationRevision: o.state.Revision, Entity: change.ID, ViewVersion: change.Version, ObserverReset: frame.Reset, ObserverOperationID: operationID,
		})
	}
}

func (o *DebugProjection) members(ctx context.Context, config world.ObserverConfiguration) ([]entity.View, foundation.Vec2, error) {
	if err := ctx.Err(); err != nil {
		return nil, foundation.Vec2{}, err
	}
	// Validate and bound the footprint before issuing any Runtime query.
	_, outer, err := config.Regions(config.Offset)
	if err != nil {
		return nil, foundation.Vec2{}, err
	}
	window := outer.Bounds()
	if window.Max.X-window.Min.X > 2*o.maximum || window.Max.Y-window.Min.Y > 2*o.maximum {
		return nil, foundation.Vec2{}, world.ErrObserverConfig
	}
	anchor := o.state.Anchor
	center := anchor.Position
	if anchor.Target != 0 {
		target, err := o.reader.View(ctx, anchor.Target)
		if err != nil {
			if !config.Enabled && errors.Is(err, entity.ErrNotFound) {
				return nil, o.state.Center, nil
			}
			return nil, center, err
		}
		center = target.Position
	}
	position := center
	center.X += config.Offset.X
	center.Y += config.Offset.Y
	inner, outer, err := config.Regions(center)
	if err != nil || !config.Enabled {
		return nil, center, err
	}
	candidates, err := o.reader.Query(ctx, outer)
	if err != nil {
		return nil, center, err
	}
	if anchor.Target != 0 {
		target, err := o.reader.View(ctx, anchor.Target)
		if err != nil {
			return nil, center, err
		}
		if target.Position != position {
			return nil, center, ErrDebugAnchorMoved
		}
	}
	visible := candidates[:0]
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, center, err
		}
		_, previous := slices.BinarySearch(o.state.Membership, candidate.ID)
		if (inner.Contains(candidate.Position) || previous && outer.Contains(candidate.Position)) && o.visible(candidate) {
			visible = append(visible, candidate)
		}
	}
	return world.LimitObserverMembership(visible, center, config.MaxEntities), center, ctx.Err()
}
