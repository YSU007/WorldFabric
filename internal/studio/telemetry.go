package studio

import (
	"context"
	"strconv"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const (
	diagnosticInterval = 750 * time.Millisecond
	diagnosticScopes   = 8
	diagnosticHistory  = 120
)

type metricScope struct {
	instance string
	world    foundation.WorldID
	space    foundation.SpaceID
}

type diagnosticSeries struct {
	updated time.Time
	frames  [][]v1.Metric
	busy    chan struct{}
}

type telemetry struct {
	mu     sync.Mutex
	scopes map[metricScope]*diagnosticSeries
}

// sample shares one sampling cadence across clients of the same instance and
// Space. It returns an immutable copy of the bounded sequence of samples.
func (t *telemetry) sample(ctx context.Context, key metricScope, source v1.Backend) ([][]v1.Metric, error) {
	t.mu.Lock()
	if t.scopes == nil {
		t.scopes = make(map[metricScope]*diagnosticSeries)
	}
	series := t.scopes[key]
	if series == nil {
		if len(t.scopes) == diagnosticScopes {
			var oldest time.Time
			var evict metricScope
			for scope, candidate := range t.scopes {
				if candidate.busy == nil && (evict.instance == "" || candidate.updated.Before(oldest)) {
					oldest, evict = candidate.updated, scope
				}
			}
			if evict.instance == "" {
				t.mu.Unlock()
				return nil, v1.ErrUnavailable
			}
			delete(t.scopes, evict)
		}
		series = &diagnosticSeries{}
		t.scopes[key] = series
	}
	if busy := series.busy; busy != nil {
		t.mu.Unlock()
		select {
		case <-busy:
			t.mu.Lock()
			defer t.mu.Unlock()
			if len(series.frames) == 0 || time.Since(series.updated) >= diagnosticInterval {
				return nil, v1.ErrUnavailable
			}
			return cloneFrames(series.frames), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if time.Since(series.updated) < diagnosticInterval {
		result := cloneFrames(series.frames)
		t.mu.Unlock()
		return result, nil
	}
	series.busy = make(chan struct{})
	t.mu.Unlock()

	current, err := source.Diagnostics(ctx, key.world, key.space)
	t.mu.Lock()
	defer t.mu.Unlock()
	close(series.busy)
	series.busy = nil
	if err != nil {
		return nil, err
	}
	if len(current) > 256 {
		return nil, v1.ErrBudget
	}
	if len(series.frames) != 0 {
		current = append(current, tickRates(series.frames[len(series.frames)-1], current)...)
	}
	if len(series.frames) == diagnosticHistory {
		copy(series.frames, series.frames[1:])
		series.frames = series.frames[:diagnosticHistory-1]
	}
	series.frames = append(series.frames, current)
	series.updated = time.Now()
	return cloneFrames(series.frames), nil
}

func cloneFrames(frames [][]v1.Metric) [][]v1.Metric {
	// The collector never mutates a published sample.
	return append([][]v1.Metric{}, frames...)
}

func tickRates(before, after []v1.Metric) []v1.Metric {
	type key struct{ scope, name string }
	samples := func(values []v1.Metric) map[key]v1.Metric {
		out := make(map[key]v1.Metric, len(values))
		for _, metric := range values {
			out[key{metric.Scope, metric.Name}] = metric
		}
		return out
	}
	a, b := samples(before), samples(after)
	delta := func(scope, name string) (uint64, bool) {
		previous, ok := a[key{scope, name}]
		current, found := b[key{scope, name}]
		x, prevErr := strconv.ParseUint(previous.Value, 10, 64)
		y, currErr := strconv.ParseUint(current.Value, 10, 64)
		return y - x, ok && found && prevErr == nil && currErr == nil && y >= x
	}
	var out []v1.Metric
	for _, current := range after {
		if current.Name != "simulation.tick" && current.Name != "tick.attempts" {
			continue
		}
		total, ok := delta(current.Scope, current.Name)
		if !ok {
			continue
		}
		if current.Name == "tick.attempts" {
			failures, ok := delta(current.Scope, "tick.failures")
			if !ok || failures > total {
				continue
			}
			total -= failures
		}
		elapsed := current.SampledAt.Sub(a[key{current.Scope, current.Name}].SampledAt).Seconds()
		if elapsed <= 0 {
			continue
		}
		out = append(out, v1.Metric{Name: "tick.success.rate", Scope: current.Scope, Unit: "hertz",
			Type: "gauge", Source: current.Source + " (sampled tick counters)", SampledAt: current.SampledAt,
			Value: strconv.FormatFloat(float64(total)/elapsed, 'g', -1, 64)})
	}
	return out
}
