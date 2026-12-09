package workload

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/profiles/mmo"
)

type liveObservation struct {
	projection *mmo.PlayerObservation
	frame      atomic.Pointer[mmo.PlayerObservationFrame]
	sampled    atomic.Bool
	leases     map[string]time.Time
	workload   bool
}

// ReadPlayerFrame reads the last successful frame consumed by a server-driven
// player. A concurrent Studio read never causes a query or advances membership.
func (p *LiveMMO) ReadPlayerFrame(id foundation.EntityID) (mmo.PlayerObservationFrame, bool) {
	observer := p.playerObserver(id)
	if observer == nil {
		return mmo.PlayerObservationFrame{}, false
	}
	frame := observer.frame.Load()
	if frame == nil {
		return mmo.PlayerObservationFrame{}, false
	}
	return *frame, true
}

const (
	maxLiveObserverLeases   = 4
	liveObservationBatch    = 16
	maxConsumersPerObserver = 8
	liveObserverLease       = 2 * time.Minute
)

func (p *LiveMMO) playerObserver(id foundation.EntityID) *liveObservation {
	p.observerMu.RLock()
	defer p.observerMu.RUnlock()
	return p.observers[id]
}

// EnsurePlayerObservation leases an actual MMO Player Observer for a player
// outside the steady workload. Existing observers keep their cursor and
// configuration. The lease keeps UI-driven work separately bounded.
func (p *LiveMMO) EnsurePlayerObservation(ctx context.Context, id foundation.EntityID, consumer string) error {
	p.observerMu.Lock()
	defer p.observerMu.Unlock()
	if p.observationClosed || p.observerEvents == nil {
		return profile.ErrDenied
	}
	if existing := p.observers[id]; existing != nil {
		if p.focusedObserverCount(id) >= maxLiveObserverLeases && len(existing.leases) == 0 {
			if existing.workload {
				return nil
			}
			return profile.ErrCapacity
		}
		if _, registered := existing.leases[consumer]; !registered && len(existing.leases) >= maxConsumersPerObserver {
			return profile.ErrCapacity
		}
		if existing.leases == nil {
			existing.leases = make(map[string]time.Time)
		}
		existing.leases[consumer] = time.Now().Add(liveObserverLease)
		return nil
	}
	if p.focusedObserverCount(id) >= maxLiveObserverLeases {
		return profile.ErrCapacity
	}
	projection, err := p.game.OpenPlayerObservation(ctx, id, p.observerEvents)
	if err != nil {
		return err
	}
	p.observers[id] = &liveObservation{projection: projection, leases: map[string]time.Time{consumer: time.Now().Add(liveObserverLease)}}
	return nil
}

// focusedObserverCount runs under observerMu and counts observations already
// receiving priority scheduling under the shared Studio reservation budget.
func (p *LiveMMO) focusedObserverCount(excluded foundation.EntityID) int {
	count := 0
	for id, observer := range p.observers {
		if id != excluded && len(observer.leases) != 0 {
			count++
		}
	}
	return count
}

// ReleasePlayerObservation releases one consumer's temporary reservation. Workload
// observers and observations still shared by another consumer keep their cursor.
func (p *LiveMMO) ReleasePlayerObservation(id foundation.EntityID, consumer string) {
	p.observerMu.Lock()
	defer p.observerMu.Unlock()
	observer := p.observers[id]
	if observer == nil || observer.leases == nil {
		return
	}
	delete(observer.leases, consumer)
	if len(observer.leases) == 0 && !observer.workload {
		p.removeObservation(id, observer)
	}
}

func (p *LiveMMO) removeObservation(id foundation.EntityID, observer *liveObservation) {
	delete(p.observers, id)
	observer.projection.Close()
	observer.frame.Store(nil)
}

func (p *LiveMMO) activeObservations(now time.Time) []*liveObservation {
	p.observerMu.Lock()
	defer p.observerMu.Unlock()
	out := make([]*liveObservation, 0, len(p.observers))
	for id, observer := range p.observers {
		for consumer, until := range observer.leases {
			if !now.Before(until) {
				delete(observer.leases, consumer)
			}
		}
		if !observer.workload && len(observer.leases) == 0 {
			p.removeObservation(id, observer)
			continue
		}
		out = append(out, observer)
	}
	return out
}

func (p *LiveMMO) focusedObservations() []*liveObservation {
	p.observerMu.RLock()
	defer p.observerMu.RUnlock()
	var out [maxLiveObserverLeases]*liveObservation
	count := 0
	for _, observer := range p.observers {
		if len(observer.leases) != 0 {
			out[count] = observer
			count++
		}
	}
	return out[:count]
}

func (p *LiveMMO) openObservations(ctx context.Context, count int) error {
	p.observers = make(map[foundation.EntityID]*liveObservation, count)
	p.observerEvents = &runtimeevents.Journal{}
	for _, id := range p.ids[:count] {
		projection, err := p.game.OpenPlayerObservation(ctx, id, p.observerEvents)
		if err != nil {
			p.closeObservations()
			return err
		}
		p.observers[id] = &liveObservation{projection: projection, workload: true}
	}
	return nil
}

// RunObservations owns the recurring capture for server-driven players. Limit
// capture concurrency independently of input and keep only the latest frame.
func (p *LiveMMO) RunObservations(ctx context.Context, interval time.Duration) {
	defer p.closeObservations()
	if p.observerEvents == nil {
		return
	}
	clock := time.NewTimer(0)
	defer clock.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-clock.C:
		}
		observers := p.activeObservations(time.Now())
		for batch := range slices.Chunk(observers, liveObservationBatch) {
			if ctx.Err() != nil {
				return
			}
			p.captureObservations(ctx, p.focusedObservations(), interval)
			p.captureObservations(ctx, batch, interval)
		}
		clock.Reset(interval)
	}
}

func (p *LiveMMO) captureObservations(ctx context.Context, observers []*liveObservation, interval time.Duration) {
	runParallelOperations(ctx, len(observers), 4, func(i int) {
		observer := observers[i]
		previous := observer.frame.Load()
		if previous != nil && time.Since(previous.SampledAt) < interval {
			return
		}
		sample, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var frame mmo.PlayerObservationFrame
		var err error
		if previous == nil {
			frame, err = observer.projection.Resync(sample)
		} else {
			frame, err = observer.projection.Capture(sample)
		}
		if err == nil {
			observer.frame.Store(&frame)
			observer.sampled.Store(true)
		} else {
			observer.frame.Store(nil)
		}
	})
}

func (p *LiveMMO) closeObservations() {
	p.observerMu.Lock()
	defer p.observerMu.Unlock()
	p.observationClosed = true
	for _, observer := range p.observers {
		observer.projection.Close()
		observer.frame.Store(nil)
	}
	clear(p.observers)
}

func (p *LiveMMO) PlayerObserverCount() int {
	p.observerMu.RLock()
	defer p.observerMu.RUnlock()
	return len(p.observers)
}

func (p *LiveMMO) SampledPlayerObservers(cutoff time.Time) (sampled, recent int) {
	p.observerMu.RLock()
	defer p.observerMu.RUnlock()
	for _, observer := range p.observers {
		if observer.sampled.Load() {
			sampled++
		}
		if frame := observer.frame.Load(); frame != nil && !frame.SampledAt.Before(cutoff) {
			recent++
		}
	}
	return sampled, recent
}

func (p *LiveMMO) PlayerObservation(ctx context.Context, id foundation.EntityID) (
	profile.PlayerAOIConfiguration, profile.PlayerObserverSample, error,
) {
	observer := p.playerObserver(id)
	if observer == nil {
		return profile.PlayerAOIConfiguration{}, profile.PlayerObserverSample{}, profile.ErrDenied
	}
	config, err := p.game.InspectPlayerObserver(ctx, id)
	if err != nil {
		return profile.PlayerAOIConfiguration{}, profile.PlayerObserverSample{}, err
	}
	sample, _ := observer.projection.PlayerObserverSample(ctx, id)
	return config, sample, nil
}

func (p *LiveMMO) ConfigurePlayerObservation(ctx context.Context, request profile.PlayerObserverConfigurationRequest) (
	profile.PlayerObserverConfigurationResult, error,
) {
	observer := p.playerObserver(request.Entity)
	if observer == nil {
		return profile.PlayerObserverConfigurationResult{}, profile.ErrDenied
	}
	projection := observer.projection
	return p.game.ConfigurePlayerObserverRequest(ctx, request, func(change profile.PlayerObserverConfigurationEvent) {
		event := change.RuntimeEvent(time.Now().UTC())
		event.PlayerObserver = true
		if sample, ok := projection.PlayerObserverSample(ctx, request.Entity); ok {
			event.ObserverRef = sample.ProjectionID
		}
		p.observerEvents.Publish(event)
	})
}

func (p *LiveMMO) ObserverEvents() *runtimeevents.Journal { return p.observerEvents }
