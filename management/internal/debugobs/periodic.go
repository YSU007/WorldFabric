package debugobs

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

const (
	maxPeriodicObservers = 4
	periodicReadBudget   = 180 * time.Millisecond
)

// Called with the registry lock. An already admitted lease does not consume
// a second slot when it updates its configuration.
func (m *Registry) admitSampling(key leaseKey, config world.ObserverConfiguration) error {
	if !config.Enabled || config.UpdateInterval == 0 {
		return nil
	}
	now := time.Now()
	active := 0
	for candidate, l := range m.leases {
		if candidate != key && l.sampleInterval != 0 && now.Before(l.expiry) {
			active++
		}
	}
	if active >= maxPeriodicObservers {
		return v1.ErrBudget
	}
	return nil
}

func (l *lease) stopSampling() {
	if l.sampleTimer != nil {
		l.sampleTimer.Stop()
		l.sampleTimer = nil
	}
	l.sampleInterval = 0
	l.lastAttempt = v1.DebugObserverSampling{}
}

func (l *lease) samplingStatus() *v1.DebugObserverSampling {
	if l.sampleInterval == 0 {
		return nil
	}
	status := l.lastAttempt
	if status.Status == "" {
		status.Status = v1.DebugSamplingScheduled
	}
	return &status
}

func (m *Registry) setSampling(key leaseKey, l *lease, config world.ObserverConfiguration) {
	interval := config.UpdateInterval
	if !config.Enabled {
		interval = 0
	}
	if interval == l.sampleInterval {
		return
	}
	l.stopSampling()
	l.sampleInterval = interval
	if interval > 0 {
		m.scheduleSample(key, l)
	}
}

// Each admitted cursor has at most one pending callback. Callbacks and
// commands use the same registry fence and no sample extends a lease.
func (m *Registry) scheduleSample(key leaseKey, l *lease) {
	var timer *time.Timer
	timer = time.AfterFunc(l.sampleInterval, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.leases[key] != l || l.sampleTimer != timer || m.lifetime.Err() != nil || !time.Now().Before(l.expiry) {
			return
		}
		deadline := time.Now().Add(periodicReadBudget)
		if l.expiry.Before(deadline) {
			deadline = l.expiry
		}
		ctx, cancel := context.WithDeadline(m.lifetime, deadline)
		// Failed reads leave the last successful membership sample intact.
		_, err := l.observer.Sample(ctx, false)
		cancel()
		status := v1.DebugSamplingSucceeded
		if err != nil {
			status = v1.DebugSamplingUnavailable
			if errors.Is(err, context.DeadlineExceeded) {
				status = v1.DebugSamplingTimedOut
			}
		}
		l.lastAttempt = v1.DebugObserverSampling{LastAttemptAt: time.Now().UTC(), Status: status}
		if m.lifetime.Err() == nil && time.Now().Before(l.expiry) {
			m.scheduleSample(key, l)
		}
	})
	l.sampleTimer = timer
}
