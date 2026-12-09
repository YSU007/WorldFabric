package world

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
	"distributed_world_engine/internal/runtimeevents"
)

const (
	MaxDebugObservers  = 32
	MaxDebugMembership = 512
)

var (
	ErrDebugObserverLimit = errors.New("debug observer capacity unavailable")
	ErrObserverConfig     = errors.New("invalid observer configuration")
	ErrObserverRevision   = errors.New("observer configuration revision mismatch")
)

type ObserverShape string

const (
	ObserverCircle           ObserverShape = "circle"
	ObserverRectangle        ObserverShape = "rectangle"
	MinDebugObserverInterval               = 250 * time.Millisecond
	MaxDebugObserverInterval               = 5 * time.Second
)

// ObserverConfiguration defines an enter region. Hysteresis adds the same
// margin to both sides of each rectangle axis, or to the circle radius.
type ObserverConfiguration struct {
	Shape                             ObserverShape
	Radius, Width, Height, Hysteresis float64
	Offset                            foundation.Vec2
	MaxEntities                       int
	Enabled                           bool
	UpdateInterval                    time.Duration
}

// ObserverAnchor follows Target when it is set, otherwise it uses Position.
type ObserverAnchor struct {
	Target   foundation.EntityID
	Position foundation.Vec2
}

// DebugMembershipWindow describes the membership differences between two
// completed samples, including changes caused by configuration updates.
type DebugMembershipWindow struct {
	From, To      time.Time
	Entered, Left int
}

// DebugObserverDiagnostics reports live registered cursors and cumulative
// configuration outcomes for the Space lifetime.
type DebugObserverDiagnostics struct {
	Open                    int64
	ConfigurationUpdates    uint64
	ConfigurationRejections uint64
}

type debugObserverCounters struct {
	open    atomic.Int64
	updates atomic.Uint64
	rejects atomic.Uint64
}

type DebugObserverSnapshot struct {
	ID, Revision        uint64
	Anchor              ObserverAnchor
	Center              foundation.Vec2
	Defaults, Effective ObserverConfiguration
	Overridden          bool
	Membership          []foundation.EntityID
	SampledAt           time.Time
	MembershipWindow    DebugMembershipWindow
	SamplingDuration    time.Duration
	// MembershipReconciliation covers the authorized set and observation frame.
	MembershipReconciliation time.Duration
}

type DebugObservation struct {
	DebugObserverSnapshot
	Frame interest.Frame
}

// DebugObserver owns a temporary observation cursor. The Space registry
// bounds the number of live cursors. Close releases its membership and slot.
type DebugObserver struct {
	cursor Observer
	mu     sync.RWMutex
	anchor ObserverAnchor
	policy func(EntityInspection) bool
	state  DebugObserverSnapshot
}

// NewDebugObserver requires an explicit trusted visibility policy. Callers own
// the cursor lifetime and decide when to sample as the world changes.
func (s *Space) NewDebugObserver(ctx context.Context, anchor ObserverAnchor, defaults ObserverConfiguration, visible func(EntityInspection) bool) (*DebugObserver, error) {
	if !anchor.Position.Valid() || anchor.Target != 0 && anchor.Position != (foundation.Vec2{}) || visible == nil {
		return nil, ErrObserverConfig
	}
	if _, _, err := defaults.Regions(defaults.Offset); err != nil {
		return nil, err
	}
	s.debugMu.Lock()
	if len(s.debugObservers) >= int(s.config.DebugObserverLimit) {
		s.debugMu.Unlock()
		return nil, ErrDebugObserverLimit
	}
	o := &DebugObserver{cursor: Observer{space: s}, anchor: anchor, policy: visible}
	// Reserve a slot without holding the registry lock during spatial reads or policy calls.
	o.cursor.id = s.nextObserver.Add(1)
	if s.debugObservers == nil {
		s.debugObservers = make(map[uint64]*DebugObserver)
	}
	s.debugObservers[o.cursor.id] = nil
	s.debugMu.Unlock()
	o.state = DebugObserverSnapshot{ID: o.cursor.id, Revision: 1, Anchor: anchor, Defaults: defaults, Effective: defaults}
	started := time.Now()
	views, center, err := o.members(ctx, defaults)
	if err != nil {
		s.removeDebugObserver(o.cursor.id)
		return nil, err
	}
	o.cursor.debugTarget = anchor.Target
	o.cursor.observationRevision = 1
	o.cursor.open()
	o.commit(views, center, defaults, false, false, started, nil, "")
	s.debugMu.Lock()
	s.debugObservers[o.cursor.id] = o
	s.debugMetrics.open.Add(1)
	s.debugMu.Unlock()
	return o, nil
}

func (s *Space) DebugObserver(id uint64) (*DebugObserver, bool) {
	s.debugMu.Lock()
	defer s.debugMu.Unlock()
	o := s.debugObservers[id]
	return o, o != nil
}

func (s *Space) DebugObserversEnabled() bool { return s.config.DebugObserverLimit > 0 }

func (s *Space) DebugObserverIDs() []uint64 {
	return s.DebugObserverIDsForTarget(0)
}

// DebugObserverIDsForTarget lists the bounded registry for an entity anchor.
// A zero target returns both entity-anchored and position-anchored observers.
func (s *Space) DebugObserverIDsForTarget(target foundation.EntityID) []uint64 {
	s.debugMu.Lock()
	defer s.debugMu.Unlock()
	ids := make([]uint64, 0, len(s.debugObservers))
	for id, observer := range s.debugObservers {
		if observer != nil && (target == 0 || observer.anchor.Target == target) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (s *Space) removeDebugObserver(id uint64) {
	s.debugMu.Lock()
	if s.debugObservers[id] != nil {
		s.debugMetrics.open.Add(-1)
	}
	delete(s.debugObservers, id)
	s.debugMu.Unlock()
}

func (o *DebugObserver) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cursor.closed != nil && !o.cursor.closed.Load() {
		o.closeLocked()
	}
}

// CloseIfRevision prevents a stale management request from removing a
// diagnostic cursor after another client has changed its configuration.
func (o *DebugObserver) CloseIfRevision(expected uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cursor.closed == nil || o.cursor.closed.Load() {
		return ErrObserverClosed
	}
	if expected != o.state.Revision {
		operationID := runtimeevents.NewObserverOperationID()
		o.configurationEvent(runtimeevents.ObserverConfigurationRejected, "revision", nil, operationID)
		return ErrObserverRevision
	}
	o.closeLocked()
	return nil
}

func (o *DebugObserver) closeLocked() {
	o.cursor.Close()
	o.state.Membership = nil
	o.cursor.space.removeDebugObserver(o.cursor.id)
}

func (o *DebugObserver) Inspect() (DebugObserverSnapshot, error) {
	return o.InspectContext(context.Background())
}

func (o *DebugObserver) InspectContext(ctx context.Context) (DebugObserverSnapshot, error) {
	if err := ctxlock.RLock(ctx, &o.mu); err != nil {
		return DebugObserverSnapshot{}, err
	}
	defer o.mu.RUnlock()
	if o.cursor.closed == nil || o.cursor.closed.Load() {
		return DebugObserverSnapshot{}, ErrObserverClosed
	}
	return o.snapshot(), nil
}

func (o *DebugObserver) Sample(ctx context.Context, resync bool) (DebugObservation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cursor.closed == nil || o.cursor.closed.Load() {
		return DebugObservation{}, ErrObserverClosed
	}
	config, override := o.state.Effective, o.state.Overridden
	started := time.Now()
	views, center, err := o.members(ctx, config)
	if err != nil {
		return DebugObservation{}, err
	}
	return o.commit(views, center, config, override, resync, started, nil, ""), nil
}

// Configure applies a complete override, or resets to the creation defaults
// when override is nil. Rejected operations leave membership and revision intact.
func (o *DebugObserver) Configure(ctx context.Context, expected uint64, override *ObserverConfiguration) (DebugObservation, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cursor.closed == nil || o.cursor.closed.Load() {
		return DebugObservation{}, ErrObserverClosed
	}
	metrics := &o.cursor.space.debugMetrics
	operationID := ""
	if o.cursor.space.lifecycle != nil {
		operationID = runtimeevents.NewObserverOperationID()
	}
	if expected != o.state.Revision {
		metrics.rejects.Add(1)
		o.configurationEvent(runtimeevents.ObserverConfigurationRejected, "revision", nil, operationID)
		return DebugObservation{}, ErrObserverRevision
	}
	config := o.state.Defaults
	if override != nil {
		config = *override
	}
	started := time.Now()
	views, center, err := o.members(ctx, config)
	if err != nil {
		reason := "sample"
		if errors.Is(err, ErrObserverConfig) {
			reason = "configuration"
		}
		metrics.rejects.Add(1)
		o.configurationEvent(runtimeevents.ObserverConfigurationRejected, reason, nil, operationID)
		return DebugObservation{}, err
	}
	var transition *runtimeevents.ObserverConfigurationTransition
	changed := config != o.state.Effective || (override != nil) != o.state.Overridden
	if changed {
		o.state.Revision++
		o.cursor.observationRevision = o.state.Revision
		if o.cursor.space.lifecycle != nil {
			transition = &runtimeevents.ObserverConfigurationTransition{
				Previous: ObserverEventConfiguration(o.state.Effective), Effective: ObserverEventConfiguration(config),
				PreviouslyOverridden: o.state.Overridden, Overridden: override != nil,
			}
		}
	}
	result := o.commit(views, center, config, override != nil, false, started, transition, operationID)
	if changed {
		metrics.updates.Add(1)
	}
	return result, nil
}

func (o *DebugObserver) snapshot() DebugObserverSnapshot {
	result := o.state
	result.Membership = slices.Clone(result.Membership)
	return result
}

func (o *DebugObserver) commit(views []entity.View, center foundation.Vec2, config ObserverConfiguration, override, resync bool, started time.Time, transition *runtimeevents.ObserverConfigurationTransition, operationID string) DebugObservation {
	reconciling := time.Now()
	o.state.ApplyMembership(views, center, config, override)
	frame := o.cursor.tracker.Diff(views, resync)
	o.state.MembershipReconciliation = time.Since(reconciling)
	if transition != nil {
		o.configurationEvent(runtimeevents.ObserverConfigurationChanged, "", transition, operationID)
		if transition.Previous.Enabled != config.Enabled {
			kind := runtimeevents.ObserverDisabled
			if config.Enabled {
				kind = runtimeevents.ObserverEnabled
			}
			o.configurationEvent(kind, "", nil, operationID)
		}
	}
	o.cursor.recordFrame(frame, operationID)
	o.state.SamplingDuration = time.Since(started)
	return DebugObservation{DebugObserverSnapshot: o.snapshot(), Frame: frame}
}

// ApplyMembership updates a snapshot from an already authorized, bounded set
// of Runtime views. It keeps membership sorted and measures actual set changes.
func (s *DebugObserverSnapshot) ApplyMembership(views []entity.View, center foundation.Vec2, config ObserverConfiguration, override bool) {
	s.Center = center
	slices.SortFunc(views, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	sampledAt := time.Now().UTC()
	if !s.SampledAt.IsZero() {
		// Resync frames contain a fresh baseline. The actual membership
		// difference still compares the two sets, without counting baseline
		// entries as new members.
		shared := 0
		for i, j := 0, 0; i < len(s.Membership) && j < len(views); {
			switch cmp.Compare(s.Membership[i], views[j].ID) {
			case -1:
				i++
			case 1:
				j++
			default:
				shared++
				i++
				j++
			}
		}
		s.MembershipWindow = DebugMembershipWindow{From: s.SampledAt, To: sampledAt,
			Entered: len(views) - shared, Left: len(s.Membership) - shared}
	}
	s.Membership = s.Membership[:0]
	for _, view := range views {
		s.Membership = append(s.Membership, view.ID)
	}
	s.Effective, s.Overridden, s.SampledAt = config, override, sampledAt
}

// ObserverEventConfiguration converts accepted Runtime configuration to its event representation.
func ObserverEventConfiguration(config ObserverConfiguration) runtimeevents.ObserverConfiguration {
	return runtimeevents.ObserverConfiguration{Shape: string(config.Shape), Radius: config.Radius,
		Width: config.Width, Height: config.Height, Hysteresis: config.Hysteresis, Offset: config.Offset,
		MaxEntities: config.MaxEntities, Enabled: config.Enabled, UpdateIntervalMS: int(config.UpdateInterval.Milliseconds())}
}

func (o *DebugObserver) configurationEvent(kind, reason string, transition *runtimeevents.ObserverConfigurationTransition, operationID string) {
	if logger := o.cursor.space.lifecycle; logger != nil {
		logger.events.Publish(runtimeevents.Event{
			Type: kind, At: time.Now().UTC(), ObserverID: o.cursor.id, ObserverEntity: o.anchor.Target,
			ObservationRevision: o.state.Revision, Reason: reason, ObserverConfiguration: transition, ObserverOperationID: operationID,
		})
	}
}

// Regions resolves the configured enter and exit geometry at the actual anchor.
func (p ObserverConfiguration) Regions(center foundation.Vec2) (interest.Region, interest.Region, error) {
	positive := func(v float64) bool { return v > 0 && !math.IsInf(v, 0) }
	if !center.Valid() || !p.Offset.Valid() || p.MaxEntities < 1 || p.MaxEntities > MaxDebugMembership ||
		p.UpdateInterval != 0 && (p.UpdateInterval < MinDebugObserverInterval || p.UpdateInterval > MaxDebugObserverInterval ||
			p.UpdateInterval%time.Millisecond != 0) || !(p.Hysteresis >= 0) || math.IsInf(p.Hysteresis, 0) {
		return interest.Region{}, interest.Region{}, ErrObserverConfig
	}
	var region func(float64) (interest.Region, error)
	switch {
	case p.Shape == ObserverCircle && positive(p.Radius) && p.Width == 0 && p.Height == 0:
		region = func(margin float64) (interest.Region, error) {
			return interest.Circle(center, p.Radius+margin)
		}
	case p.Shape == ObserverRectangle && p.Radius == 0 && positive(p.Width) && positive(p.Height):
		region = func(margin float64) (interest.Region, error) {
			half := foundation.Vec2{X: p.Width/2 + margin, Y: p.Height/2 + margin}
			return interest.Rectangle(foundation.Bounds{Min: foundation.Vec2{X: center.X - half.X, Y: center.Y - half.Y}, Max: foundation.Vec2{X: center.X + half.X, Y: center.Y + half.Y}})
		}
	default:
		return interest.Region{}, interest.Region{}, ErrObserverConfig
	}
	inner, err := region(0)
	if err != nil || inner.Bounds().Min.X == inner.Bounds().Max.X || inner.Bounds().Min.Y == inner.Bounds().Max.Y {
		return interest.Region{}, interest.Region{}, ErrObserverConfig
	}
	outer, err := region(p.Hysteresis)
	if err != nil {
		return interest.Region{}, interest.Region{}, ErrObserverConfig
	}
	return inner, outer, nil
}

func (o *DebugObserver) members(ctx context.Context, config ObserverConfiguration) ([]entity.View, foundation.Vec2, error) {
	candidates, center, err := o.candidates(ctx, config)
	if err != nil {
		return nil, center, err
	}
	visible := make([]entity.View, 0, min(len(candidates), config.MaxEntities))
	for _, view := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, center, err
		}
		if o.policy(view) {
			visible = append(visible, entity.View{ID: view.ID, Kind: view.Kind, Position: view.Position, Version: view.ViewVersion})
		}
	}
	return LimitObserverMembership(visible, center, config.MaxEntities), center, ctx.Err()
}

// LimitObserverMembership ranks the already admitted subjects by distance
// and then by entity identity. The caller owns the candidate slice.
func LimitObserverMembership(visible []entity.View, center foundation.Vec2, limit int) []entity.View {
	if len(visible) <= limit {
		return visible
	}
	distance := func(view entity.View) float64 { return math.Hypot(view.Position.X-center.X, view.Position.Y-center.Y) }
	slices.SortFunc(visible, func(a, b entity.View) int {
		return cmp.Or(cmp.Compare(distance(a), distance(b)), cmp.Compare(a.ID, b.ID))
	})
	return visible[:limit]
}

func (o *DebugObserver) candidates(ctx context.Context, config ObserverConfiguration) ([]EntityInspection, foundation.Vec2, error) {
	s := o.cursor.space
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return nil, foundation.Vec2{}, err
	}
	defer s.mu.RUnlock()
	center := o.anchor.Position
	if o.anchor.Target != 0 {
		target := s.entities[o.anchor.Target]
		if target == nil {
			// A removed target still permits disabling and closing the observer.
			if !config.Enabled {
				_, _, err := config.Regions(o.state.Center)
				if err != nil {
					return nil, o.state.Center, err
				}
				return nil, o.state.Center, ctx.Err()
			}
			return nil, center, entity.ErrNotFound
		}
		center = target.record.Position()
	}
	center.X += config.Offset.X
	center.Y += config.Offset.Y
	inner, outer, err := config.Regions(center)
	if err != nil || !config.Enabled {
		return nil, center, err
	}
	if len(s.cells) > maxInspectionCells {
		return nil, center, spatial.ErrQueryBudget
	}
	budget := maxInspectionWork
	var views []EntityInspection
	for _, cell := range s.topology.layout.Intersect(nil, outer.Bounds()) {
		index, ok := s.cells[cell].real.(spatial.BoundedIndex)
		if !ok {
			return nil, center, ErrInspectionIndex
		}
		err := index.VisitBounds(ctx, outer.Bounds(), &budget, func(id foundation.EntityID) {
			p := s.entities[id]
			_, seen := slices.BinarySearch(o.state.Membership, id)
			if inner.Contains(p.record.Position()) || seen && outer.Contains(p.record.Position()) {
				views = append(views, inspectPlacement(id, p))
			}
		})
		if err != nil {
			return nil, center, err
		}
	}
	return views, center, ctx.Err()
}
