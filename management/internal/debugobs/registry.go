// Package debugobs manages bounded temporary diagnostic observation leases.
package debugobs

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/ctxlock"
	v1 "distributed_world_engine/management/v1"
)

type Cursor interface {
	InspectContext(context.Context) (world.DebugObserverSnapshot, error)
	InspectLocation(context.Context) (world.ObserverLocation, error)
	Configure(context.Context, uint64, *world.ObserverConfiguration) (world.DebugObservation, error)
	Sample(context.Context, bool) (world.DebugObservation, error)
	CloseIfRevision(uint64) error
	Close()
}

type Factory func(context.Context, world.ObserverAnchor, world.ObserverConfiguration) (Cursor, error)

const LeaseDuration = 5 * time.Minute

type leaseKey struct {
	space foundation.SpaceID
	id    uint64
}

type lease struct {
	observer       Cursor
	requestID      string
	anchor         world.ObserverAnchor
	defaults       world.ObserverConfiguration
	expiry         time.Time
	timer          *time.Timer
	sampleTimer    *time.Timer
	sampleInterval time.Duration
	lastAttempt    v1.DebugObserverSampling
}

type Registry struct {
	mu       sync.RWMutex
	lifetime context.Context
	duration time.Duration
	leases   map[leaseKey]*lease
}

func NewRegistry(lifetime context.Context, duration time.Duration) *Registry {
	m := &Registry{lifetime: lifetime, duration: duration, leases: make(map[leaseKey]*lease)}
	context.AfterFunc(lifetime, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		for key := range m.leases {
			m.close(key)
		}
	})
	return m
}

func (m *Registry) close(key leaseKey) {
	lease := m.leases[key]
	lease.timer.Stop()
	lease.stopSampling()
	lease.observer.Close()
	delete(m.leases, key)
}

func (m *Registry) LeaseStatus(ctx context.Context, space foundation.SpaceID, id uint64) (time.Time, *v1.DebugObserverSampling, error) {
	if err := ctxlock.RLock(ctx, &m.mu); err != nil {
		return time.Time{}, nil, err
	}
	defer m.mu.RUnlock()
	if lease := m.leases[leaseKey{space, id}]; lease != nil {
		return lease.expiry, lease.samplingStatus(), nil
	}
	return time.Time{}, nil, nil
}

// Manage executes an already validated and authorized command.
func (m *Registry) Manage(ctx context.Context, target v1.ControlScope, command v1.DebugObserverCommand,
	create Factory, source string,
) (v1.DebugObserverReceipt, error) {
	if err := ctxlock.Lock(ctx, &m.mu); err != nil {
		return v1.DebugObserverReceipt{}, err
	}
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return v1.DebugObserverReceipt{}, err
	}
	if m.lifetime.Err() != nil {
		return v1.DebugObserverReceipt{}, v1.ErrUnavailable
	}
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(m.lifetime, cancel)
	defer stop()
	receipt := v1.DebugObserverReceipt{ControlScope: target, Action: command.Action, ID: command.ID, Entered: []string{}, Left: []string{}}
	if command.Action == v1.ObserverCreate {
		snapshot, expiry, err := m.create(requestCtx, target.SpaceID, command, create)
		if err != nil {
			return v1.DebugObserverReceipt{}, err
		}
		receipt.ID, receipt.Observer = snapshot.ID, Projection(snapshot, source)
		receipt.Observer.LeaseExpiresAt = expiry
		receipt.Observer.Sampling = CurrentSampling(snapshot, m.leases[leaseKey{target.SpaceID, snapshot.ID}].samplingStatus())
		return receipt, nil
	}
	key := leaseKey{target.SpaceID, command.ID}
	lease := m.leases[key]
	if lease == nil {
		return v1.DebugObserverReceipt{}, v1.ErrNotFound
	}
	if !time.Now().Before(lease.expiry) {
		m.close(key)
		return v1.DebugObserverReceipt{}, v1.ErrNotFound
	}
	cursor := lease.observer
	var (
		frame world.DebugObservation
		err   error
	)
	switch command.Action {
	case v1.ObserverRemove:
		if err := cursor.CloseIfRevision(command.ExpectedRevision); err != nil {
			return v1.DebugObserverReceipt{}, err
		}
		lease.timer.Stop()
		lease.stopSampling()
		delete(m.leases, key)
		return receipt, nil
	case v1.ObserverConfigure, v1.ObserverReset:
		config := lease.defaults
		var override *world.ObserverConfiguration
		if command.Action == v1.ObserverConfigure {
			config = RuntimeConfiguration(*command.Configuration)
			override = &config
		}
		if admissionErr := m.admitSampling(key, config); admissionErr != nil {
			current, err := cursor.InspectContext(requestCtx)
			if err != nil {
				return v1.DebugObserverReceipt{}, err
			}
			if current.Revision == command.ExpectedRevision {
				return v1.DebugObserverReceipt{}, admissionErr
			}
		}
		frame, err = cursor.Configure(requestCtx, command.ExpectedRevision, override)
		if err == nil {
			lease.lastAttempt = v1.DebugObserverSampling{}
			m.setSampling(key, lease, frame.Effective)
		}
	case v1.ObserverResync:
		frame, err = cursor.Sample(requestCtx, true)
		if err == nil {
			lease.lastAttempt = v1.DebugObserverSampling{}
		}
	}
	if err != nil {
		return v1.DebugObserverReceipt{}, err
	}
	receipt.Observer = Projection(frame.DebugObserverSnapshot, source)
	receipt.Observer.LeaseExpiresAt = lease.expiry
	receipt.Observer.Sampling = lease.samplingStatus()
	for _, change := range frame.Frame.Changes {
		switch change.Kind {
		case interest.Enter:
			if !frame.Frame.Reset {
				receipt.Entered = append(receipt.Entered, strconv.FormatUint(uint64(change.ID), 10))
			}
		case interest.Leave:
			receipt.Left = append(receipt.Left, strconv.FormatUint(uint64(change.ID), 10))
		}
	}
	return receipt, nil
}

func (m *Registry) create(ctx context.Context, space foundation.SpaceID, command v1.DebugObserverCommand, create Factory) (world.DebugObserverSnapshot, time.Time, error) {
	anchor := world.ObserverAnchor{Target: command.Target}
	if command.Position != nil {
		anchor.Position = *command.Position
	}
	defaults := RuntimeConfiguration(*command.Configuration)
	for key, lease := range m.leases {
		if !time.Now().Before(lease.expiry) {
			m.close(key)
			continue
		}
		if key.space == space && lease.requestID == command.RequestID {
			if anchor != lease.anchor || defaults != lease.defaults {
				return world.DebugObserverSnapshot{}, time.Time{}, v1.ErrConflict
			}
			snapshot, err := lease.observer.InspectContext(ctx)
			return snapshot, lease.expiry, err
		}
	}
	if len(m.leases) >= world.MaxDebugObservers {
		return world.DebugObserverSnapshot{}, time.Time{}, v1.ErrBudget
	}
	if err := m.admitSampling(leaseKey{}, defaults); err != nil {
		return world.DebugObserverSnapshot{}, time.Time{}, err
	}
	cursor, err := create(ctx, anchor, defaults)
	if err != nil {
		return world.DebugObserverSnapshot{}, time.Time{}, err
	}
	snapshot, err := cursor.InspectContext(ctx)
	if err != nil {
		cursor.Close()
		return world.DebugObserverSnapshot{}, time.Time{}, err
	}
	key := leaseKey{space, snapshot.ID}
	lease := &lease{observer: cursor, requestID: command.RequestID, anchor: anchor, defaults: defaults,
		expiry: time.Now().UTC().Add(m.duration)}
	m.leases[key] = lease
	lease.timer = time.AfterFunc(m.duration, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.leases[key] == lease {
			m.close(key)
		}
	})
	m.setSampling(key, lease, snapshot.Effective)
	return snapshot, lease.expiry, nil
}

func RuntimeConfiguration(config v1.DebugObserverConfiguration) world.ObserverConfiguration {
	return world.ObserverConfiguration{
		Shape: world.ObserverShape(config.Shape), Radius: config.Radius, Width: config.Width, Height: config.Height,
		Hysteresis: config.Hysteresis, Offset: config.Offset, MaxEntities: config.MaxEntities, Enabled: config.Enabled, UpdateInterval: time.Duration(config.UpdateIntervalMS) * time.Millisecond,
	}
}

func (m *Registry) Active() bool { return m != nil && m.lifetime.Err() == nil }

// Count samples live leases by Space without reading an Observer's members.
func (m *Registry) Count(ctx context.Context, space foundation.SpaceID) (uint64, time.Time, error) {
	if err := ctxlock.RLock(ctx, &m.mu); err != nil {
		return 0, time.Time{}, err
	}
	defer m.mu.RUnlock()
	now := time.Now().UTC()
	var open uint64
	for key, entry := range m.leases {
		if key.space == space && now.Before(entry.expiry) {
			open++
		}
	}
	return open, now, ctx.Err()
}

// Locations reads only eligible retained centers from the selected Space.
func (m *Registry) Locations(ctx context.Context, space foundation.SpaceID) ([]world.ObserverLocation, error) {
	if err := ctxlock.RLock(ctx, &m.mu); err != nil {
		return nil, err
	}
	leases := make([]*lease, 0, len(m.leases))
	now := time.Now()
	for key, entry := range m.leases {
		if key.space == space && now.Before(entry.expiry) {
			leases = append(leases, entry)
		}
	}
	m.mu.RUnlock()
	result := make([]world.ObserverLocation, 0, len(leases))
	for _, entry := range leases {
		center, err := entry.observer.InspectLocation(ctx)
		if errors.Is(err, world.ErrObserverClosed) || !time.Now().Before(entry.expiry) {
			continue
		}
		if err != nil {
			return nil, err
		}
		result = append(result, center)
	}
	return result, ctx.Err()
}

func (m *Registry) IDs(ctx context.Context, space foundation.SpaceID, target foundation.EntityID) ([]uint64, error) {
	if err := ctxlock.RLock(ctx, &m.mu); err != nil {
		return nil, err
	}
	defer m.mu.RUnlock()
	now := time.Now()
	ids := make([]uint64, 0, len(m.leases))
	for key, entry := range m.leases {
		if key.space == space && now.Before(entry.expiry) && (target == 0 || target == entry.anchor.Target) {
			ids = append(ids, key.id)
		}
	}
	slices.Sort(ids)
	return ids, ctx.Err()
}

func (m *Registry) Inspect(ctx context.Context, space foundation.SpaceID, id uint64, source string) (*v1.DebugObserver, error) {
	if err := ctxlock.RLock(ctx, &m.mu); err != nil {
		return nil, err
	}
	entry := m.leases[leaseKey{space, id}]
	if entry == nil || !time.Now().Before(entry.expiry) {
		m.mu.RUnlock()
		return nil, v1.ErrNotFound
	}
	cursor, expiry, sampling := entry.observer, entry.expiry, entry.samplingStatus()
	m.mu.RUnlock()
	snapshot, err := cursor.InspectContext(ctx)
	if err != nil {
		return nil, err
	}
	if !time.Now().Before(expiry) {
		return nil, v1.ErrNotFound
	}
	result := Projection(snapshot, source)
	result.LeaseExpiresAt = expiry
	result.Sampling = CurrentSampling(snapshot, sampling)
	return result, nil
}

// CurrentSampling omits an attempt superseded by a newer successful snapshot.
func CurrentSampling(snapshot world.DebugObserverSnapshot, sampling *v1.DebugObserverSampling) *v1.DebugObserverSampling {
	if !snapshot.Effective.Enabled || snapshot.Effective.UpdateInterval == 0 {
		return nil
	}
	if sampling != nil && sampling.LastAttemptAt.Before(snapshot.SampledAt) {
		return &v1.DebugObserverSampling{Status: v1.DebugSamplingScheduled}
	}
	return sampling
}

func ManagementError(err error) error {
	switch {
	case errors.Is(err, world.ErrObserverConfig), errors.Is(err, world.ErrInspectionQuery), errors.Is(err, profile.ErrInput):
		return v1.ErrBadQuery
	case errors.Is(err, world.ErrObserverRevision), errors.Is(err, profile.ErrDebugAnchorMoved):
		return v1.ErrConflict
	case errors.Is(err, world.ErrDebugObserverLimit), errors.Is(err, spatial.ErrQueryBudget), errors.Is(err, profile.ErrCapacity):
		return v1.ErrBudget
	case errors.Is(err, entity.ErrNotFound), errors.Is(err, world.ErrObserverClosed):
		return v1.ErrNotFound
	case errors.Is(err, profile.ErrUnavailable):
		return v1.ErrUnavailable
	case errors.Is(err, world.ErrInspectionIndex):
		return v1.ErrUnsupported
	case errors.Is(err, profile.ErrDenied):
		return v1.ErrForbidden
	default:
		return err
	}
}
