package load

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

type DebugObserverWork struct {
	CadenceMS      int      `json:"cadenceMs,omitempty"`
	Samples        int      `json:"samples"`
	Updates        int      `json:"configurationUpdates"`
	Enters         int      `json:"enters"`
	Leaves         int      `json:"leaves"`
	Reconciliation Latency  `json:"membershipReconciliation"`
	Configuration  *Latency `json:"configurationLatency,omitempty"`
}

func configuredLoadObserver(ctx context.Context, sample sampleWorld, config Config) (*world.DebugObserver, error) {
	return sample.space.NewDebugObserver(ctx, world.ObserverAnchor{Target: 1},
		world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: float64(max(24, config.observerRadius())),
			MaxEntities: 64, Enabled: true}, func(e world.EntityInspection) bool {
			// This fixture's diagnostics policy allows only odd entity IDs.
			return e.ID%2 == 1
		})
}

func observeDebugConfiguration(ctx context.Context, observer *world.DebugObserver, interval time.Duration, change bool) (DebugObserverWork, error) {
	var work DebugObserverWork
	var samples, writes []int64
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var previous map[foundation.EntityID]bool
	var prior world.DebugObservation
	for ctx.Err() == nil {
		var current world.DebugObservation
		var err error
		if change && previous != nil {
			var next *world.ObserverConfiguration
			expected := prior.Defaults
			if !prior.Overridden {
				expected.Radius, expected.MaxEntities = 4, 1
				next = &expected
			}
			start := time.Now()
			current, err = observer.Configure(ctx, prior.Revision, next)
			if err == nil {
				if current.Revision != prior.Revision+1 || current.Effective != expected || current.Overridden == prior.Overridden {
					return work, errors.New("observer accepted a different configuration or revision")
				}
				writes = append(writes, time.Since(start).Nanoseconds())
				work.Updates++
			}
		} else {
			current, err = observer.Sample(ctx, previous == nil)
			if err == nil && previous != nil && (current.Revision != prior.Revision || current.Effective != prior.Effective) {
				return work, errors.New("sampling alone changed observer settings")
			}
		}
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				break
			}
			return work, err
		}
		if current.SampledAt.IsZero() || current.SamplingDuration <= 0 ||
			len(current.Membership) > current.Effective.MaxEntities || !slices.Contains(current.Membership, 1) {
			return work, errors.New("observer did not sample the expected anchor and member budget")
		}
		members := make(map[foundation.EntityID]bool, len(current.Membership))
		entered, left := 0, 0
		for _, id := range current.Membership {
			if id%2 != 1 || members[id] {
				return work, errors.New("observer sample disagrees with its visibility policy or unique membership")
			}
			members[id] = true
			if !previous[id] {
				entered++
			}
		}
		if previous != nil {
			for id := range previous {
				if !members[id] {
					left++
				}
			}
			if entered != current.MembershipWindow.Entered || left != current.MembershipWindow.Left {
				return work, errors.New("observer enter/leave counts disagree with successive Runtime samples")
			}
			work.Enters, work.Leaves = work.Enters+entered, work.Leaves+left
		}
		previous, prior = members, current
		work.Samples++
		samples = append(samples, current.SamplingDuration.Nanoseconds())
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	work.Reconciliation = percentiles(samples)
	if len(writes) != 0 {
		latency := percentiles(writes)
		work.Configuration = &latency
	}
	return work, nil
}

func observeManagedDebugLease(ctx context.Context, backend *local.Backend, config Config) (work DebugObserverWork, err error) {
	scope := v1.ControlScope{InstanceID: backend.InstanceID(), WorldID: WorldID, SpaceID: SpaceID}
	cadence := max(int(world.MinDebugObserverInterval/time.Millisecond), config.IntervalMS)
	work.CadenceMS = cadence
	settings := v1.DebugObserverConfiguration{
		Shape: "circle", Radius: float64(max(24, config.observerRadius())), MaxEntities: 64,
		Enabled: true, UpdateIntervalMS: cadence,
	}
	created, err := backend.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverCreate, RequestID: "load-managed-debug", Target: 1, Configuration: &settings,
	})
	if err != nil {
		return work, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, closeErr := backend.ManageDebugObserver(cleanup, scope, v1.DebugObserverCommand{
			Action: v1.ObserverRemove, ID: created.ID, ExpectedRevision: 1,
		})
		err = errors.Join(err, closeErr)
	}()
	prior := created.Observer
	if prior == nil || prior.Sampling == nil || prior.Sampling.Status != v1.DebugSamplingScheduled ||
		prior.SampledAt.IsZero() || !slices.Contains(prior.Membership, "1") {
		return work, errors.New("managed observer did not contain its Runtime anchor")
	}
	query := v1.DebugObserverQuery{World: WorldID, Space: SpaceID, Observer: created.ID}
	var timings []int64
	poll := time.NewTicker(time.Duration(cadence) * time.Millisecond / 4)
	defer poll.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			work.Reconciliation = percentiles(timings)
			return work, nil
		case <-poll.C:
		}
		result, err := backend.DebugObservers(ctx, query)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				break
			}
			return work, err
		}
		current := result.Observer
		if !result.Matches(query, scope.InstanceID) || current == nil || current.Revision != 1 ||
			current.Effective != settings || current.Sampling == nil || len(current.Membership) > settings.MaxEntities ||
			!slices.Contains(current.Membership, "1") {
			return work, errors.New("managed observation scope, configuration or actual membership differs")
		}
		switch current.Sampling.Status {
		case v1.DebugSamplingScheduled:
			continue
		case v1.DebugSamplingSucceeded:
		default:
			return work, fmt.Errorf("managed observer reported %s during the load phase", current.Sampling.Status)
		}
		if !current.SampledAt.After(prior.SampledAt) {
			continue
		}
		if current.Sampling.LastAttemptAt.IsZero() || current.Sampling.LastAttemptAt.Before(current.SampledAt) {
			return work, errors.New("managed sample execution completed before its Runtime observation")
		}
		if current.Diagnostics == nil || current.Diagnostics.MembershipWindow == nil {
			return work, errors.New("managed sample has no membership reconciliation evidence")
		}
		membership := current.Diagnostics.MembershipWindow
		if !membership.From.Equal(prior.SampledAt) || !membership.To.Equal(current.SampledAt) {
			return work, errors.New("managed observation polling missed a retained sample")
		}
		entered, left := 0, 0
		for _, id := range current.Membership {
			if !slices.Contains(prior.Membership, id) {
				entered++
			}
		}
		for _, id := range prior.Membership {
			if !slices.Contains(current.Membership, id) {
				left++
			}
		}
		if entered != membership.Entered || left != membership.Left || current.Diagnostics.MembershipReconciliationNs <= 0 {
			return work, errors.New("managed member changes disagree with the actual retained Runtime samples")
		}
		work.Enters += entered
		work.Leaves += left
		work.Samples++
		timings = append(timings, current.Diagnostics.MembershipReconciliationNs)
		prior = current
	}
	work.Reconciliation = percentiles(timings)
	return work, nil
}
