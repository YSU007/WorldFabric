package studio

import (
	"context"
	"math"
	"net/url"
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
	// The largest group can contain eight Workers plus four dependent nodes.
	maxDiagnosticSamples        = 400
	maxDiagnosticHistorySamples = diagnosticHistory * 320
	maxMetricHistorySamples     = diagnosticHistory * (MaxWorkerSources + MaxDiagnosticSources)
)

type metricScope struct {
	instance     string
	world        foundation.WorldID
	space        foundation.SpaceID
	partialReads bool
}

type diagnosticSeries struct {
	updated time.Time
	frames  [][]v1.Metric
	samples int
	busy    chan struct{}
}

type telemetry struct {
	traffic observationTraffic
	mu      sync.Mutex
	scopes  map[metricScope]*diagnosticSeries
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
	if err == nil {
		current = t.traffic.appendMetrics(key, current)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	close(series.busy)
	series.busy = nil
	if err != nil {
		return nil, err
	}
	if len(series.frames) != 0 {
		current = append(current, diagnosticRates(series.frames[len(series.frames)-1], current)...)
	}
	if len(current) > maxDiagnosticSamples {
		return nil, v1.ErrBudget
	}
	series.appendFrame(current)
	series.updated = time.Now()
	return cloneFrames(series.frames), nil
}

func (s *diagnosticSeries) appendFrame(frame []v1.Metric) {
	drop := 0
	for len(s.frames)-drop >= diagnosticHistory || s.samples+len(frame) > maxDiagnosticHistorySamples {
		s.samples -= len(s.frames[drop])
		drop++
	}
	if drop > 0 {
		kept := copy(s.frames, s.frames[drop:])
		clear(s.frames[kept:])
		s.frames = s.frames[:kept]
	}
	s.frames = append(s.frames, frame)
	s.samples += len(frame)
}

func cloneFrames(frames [][]v1.Metric) [][]v1.Metric {
	// The collector never mutates a published sample.
	return append([][]v1.Metric{}, frames...)
}

func diagnosticHistoryQuery(query url.Values, report bool) (string, time.Duration, error) {
	names, windows := query["historyMetric"], query["historyWindowSeconds"]
	if len(names) == 0 && len(windows) == 0 {
		return "", 0, nil
	}
	if !report || len(names) != 1 || len(windows) != 1 || names[0] == "" || len(names[0]) > 128 {
		return "", 0, v1.ErrBadQuery
	}
	seconds, err := strconv.Atoi(windows[0])
	if err != nil || seconds <= 0 || seconds > 120 {
		return "", 0, v1.ErrBadQuery
	}
	return names[0], time.Duration(seconds) * time.Second, nil
}

func retainedMetric(frames [][]v1.Metric, name string, since time.Time) []v1.Metric {
	result := make([]v1.Metric, 0)
	for i := len(frames) - 1; i >= 0; i-- {
		for _, sample := range frames[i] {
			if sample.Name == name && sample.Type != "histogram" && !sample.SampledAt.Before(since) {
				result = append(result, sample)
			}
			if len(result) == maxMetricHistorySamples {
				return result
			}
		}
	}
	return result
}

type counterRate struct {
	source     string
	sourceUnit string
	name       string
	unit       string
}

var counterRates = map[string]counterRate{
	"rpc.attempts":                 {source: "meshnode.worker", sourceUnit: "call", name: "rpc.authority.rate", unit: "call/second"},
	"ghost.boundary.payload_bytes": {source: "meshnode.worker", sourceUnit: "byte", name: "ghost.boundary.payload_rate", unit: "byte/second"},
	"replica.bytes":                {source: "meshnode.worker", sourceUnit: "byte", name: "replica.egress.rate", unit: "byte/second"},
	v1.MetricServiceSocketReceived: {source: v1.MetricSourceServiceSocket, sourceUnit: "byte", name: "service.socket.receive_rate", unit: "byte/second"},
	v1.MetricServiceSocketSent:     {source: v1.MetricSourceServiceSocket, sourceUnit: "byte", name: "service.socket.send_rate", unit: "byte/second"},
}

func diagnosticRates(before, after []v1.Metric) []v1.Metric {
	type key struct{ scope, name, instance string }
	samples := func(values []v1.Metric) map[key]v1.Metric {
		out := make(map[key]v1.Metric, len(values))
		for _, metric := range values {
			out[key{metric.Scope, metric.Name, metric.InstanceID}] = metric
		}
		return out
	}
	a, b := samples(before), samples(after)
	delta := func(scope, name, instance string) (uint64, bool) {
		previous, ok := a[key{scope, name, instance}]
		current, found := b[key{scope, name, instance}]
		x, prevErr := strconv.ParseUint(previous.Value, 10, 64)
		y, currErr := strconv.ParseUint(current.Value, 10, 64)
		return y - x, ok && found && prevErr == nil && currErr == nil && y >= x
	}
	floatDelta := func(scope, name, instance string) (float64, bool) {
		before, ok := a[key{scope, name, instance}]
		after, found := b[key{scope, name, instance}]
		x, prevErr := strconv.ParseFloat(before.Value, 64)
		y, currErr := strconv.ParseFloat(after.Value, 64)
		return y - x, found && ok && before.SampledAt.Before(after.SampledAt) && prevErr == nil && currErr == nil &&
			y >= x && x >= 0 && !math.IsInf(y, 0)
	}
	var out []v1.Metric
	for _, current := range after {
		if spec, monitored := counterRates[current.Name]; monitored {
			previous := a[key{current.Scope, current.Name, current.InstanceID}]
			if rate, valid := sampledCounterRate(previous, current, spec); valid {
				out = append(out, rate)
			}
			continue
		}
		if current.Name == v1.MetricProcessCPUTotal {
			if total, ok := floatDelta(current.Scope, current.Name, current.InstanceID); ok {
				previous := a[key{current.Scope, current.Name, current.InstanceID}]
				seconds := current.SampledAt.Sub(previous.SampledAt).Seconds()
				out = append(out, v1.Metric{Name: v1.MetricProcessCPUCores, Scope: current.Scope, Unit: "logical-core",
					Type: "gauge", Value: strconv.FormatFloat(total/seconds, 'g', -1, 64), InstanceID: current.InstanceID,
					Source: current.Source + " (sampled CPU time)", SampledAt: current.SampledAt})
			}
			continue
		}
		if current.Name == v1.MetricGoCPUAvailable {
			capacity, ok := floatDelta(current.Scope, v1.MetricGoCPUAvailable, current.InstanceID)
			idle, found := floatDelta(current.Scope, v1.MetricGoCPUIdle, current.InstanceID)
			if ok && found && capacity > 0 && idle <= capacity &&
				current.SampledAt.Equal(b[key{current.Scope, v1.MetricGoCPUIdle, current.InstanceID}].SampledAt) &&
				a[key{current.Scope, v1.MetricGoCPUAvailable, current.InstanceID}].SampledAt.Equal(a[key{current.Scope, v1.MetricGoCPUIdle, current.InstanceID}].SampledAt) {
				out = append(out, v1.Metric{Name: v1.MetricGoCPUBusyShare, Scope: current.Scope, Unit: "percent", Type: "gauge", InstanceID: current.InstanceID,
					Value: strconv.FormatFloat(100*(capacity-idle)/capacity, 'g', -1, 64), SampledAt: current.SampledAt,
					Source: "go.runtime.metrics (estimated CPU class deltas)"})
			}
			continue
		}
		if current.Name != "simulation.tick" && current.Name != "tick.attempts" {
			continue
		}
		total, ok := delta(current.Scope, current.Name, current.InstanceID)
		if !ok {
			continue
		}
		if current.Name == "tick.attempts" {
			failures, ok := delta(current.Scope, "tick.failures", current.InstanceID)
			if !ok || failures > total {
				continue
			}
			total -= failures
		}
		elapsed := current.SampledAt.Sub(a[key{current.Scope, current.Name, current.InstanceID}].SampledAt).Seconds()
		if elapsed <= 0 {
			continue
		}
		out = append(out, v1.Metric{Name: "tick.success.rate", Scope: current.Scope, Unit: "hertz",
			Type: "gauge", InstanceID: current.InstanceID, Source: current.Source + " (sampled tick counters)", SampledAt: current.SampledAt,
			Value: strconv.FormatFloat(float64(total)/elapsed, 'g', -1, 64)})
	}
	return out
}

func sampledCounterRate(previous, current v1.Metric, spec counterRate) (v1.Metric, bool) {
	elapsed := current.SampledAt.Sub(previous.SampledAt).Seconds()
	from, fromErr := strconv.ParseUint(previous.Value, 10, 64)
	to, toErr := strconv.ParseUint(current.Value, 10, 64)
	if fromErr != nil || toErr != nil || to < from || current.InstanceID == "" || elapsed <= 0 ||
		current.Type != "counter" || previous.Type != current.Type || current.Source != spec.source ||
		current.Source != previous.Source || current.Unit != spec.sourceUnit || previous.Unit != current.Unit {
		return v1.Metric{}, false
	}
	return v1.Metric{
		Name: spec.name, Scope: current.Scope, Unit: spec.unit, Type: "gauge",
		InstanceID: current.InstanceID, Source: current.Source + " (sampled counter)",
		SampledAt: current.SampledAt, Value: strconv.FormatFloat(float64(to-from)/elapsed, 'g', -1, 64),
	}, true
}
