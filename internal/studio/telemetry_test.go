package studio

import (
	"context"
	"errors"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

type metricSource struct {
	v1.Backend
	number atomic.Uint64
}

func (s *metricSource) Diagnostics(context.Context, foundation.WorldID, foundation.SpaceID) ([]v1.Metric, error) {
	s.number.Add(1)
	return []v1.Metric{{Name: "simulation.tick", Scope: "world", SampledAt: time.Now(), Value: "1"}}, nil
}

func TestTelemetrySharesSampleAndScope(t *testing.T) {
	var collector telemetry
	source := &metricSource{}
	for range 2 {
		series, err := collector.sample(context.Background(), metricScope{instance: "id", world: "world", space: "space"}, source)
		if err != nil || len(series) != 1 || series[0][0].Value != "1" {
			t.Fatalf("sample %+v %v", series, err)
		}
	}
	if source.number.Load() != 1 {
		t.Fatal("repeated client read duplicated the runtime request")
	}
	if _, err := collector.sample(context.Background(), metricScope{instance: "different-id", world: "world", space: "space"}, source); err != nil || source.number.Load() != 2 {
		t.Fatalf("new incarnation did not get separate telemetry: %v", err)
	}
}

func TestTickRateUsesSuccessfulDeltaAndSampleTime(t *testing.T) {
	start := time.Unix(100, 0)
	end := start.Add(2 * time.Second)
	before := []v1.Metric{
		{Scope: "east", Name: "tick.attempts", Value: "10", SampledAt: start},
		{Scope: "east", Name: "tick.failures", Value: "2", SampledAt: start},
	}
	after := []v1.Metric{
		{Scope: "east", Name: "tick.attempts", Value: "20", SampledAt: end},
		{Scope: "east", Name: "tick.failures", Value: "4", SampledAt: end},
	}
	result := diagnosticRates(before, after)
	if len(result) != 1 || result[0].Name != "tick.success.rate" || result[0].Value != "4" || result[0].Unit != "hertz" {
		t.Fatalf("successful tick rate %+v", result)
	}
	after[0].Value = "1"
	if reset := diagnosticRates(before, after); len(reset) != 0 {
		t.Fatalf("reset counter produced an artificial sample: %+v", reset)
	}
}

func TestGoCPUBusyShareUsesAlignedRuntimeCounters(t *testing.T) {
	start := time.Unix(100, 0)
	end := start.Add(time.Second)
	before := []v1.Metric{
		{Scope: "east", Name: v1.MetricGoCPUAvailable, Value: "8", SampledAt: start},
		{Scope: "east", Name: v1.MetricGoCPUIdle, Value: "6", SampledAt: start},
	}
	after := []v1.Metric{
		{Scope: "east", Name: v1.MetricGoCPUAvailable, Value: "12", SampledAt: end},
		{Scope: "east", Name: v1.MetricGoCPUIdle, Value: "9", SampledAt: end},
	}
	series := diagnosticRates(before, after)
	if len(series) != 1 || series[0].Name != v1.MetricGoCPUBusyShare || series[0].Value != "25" {
		t.Fatalf("unexpected bounded CPU share: %+v", series)
	}
	after[1].SampledAt = start
	if series := diagnosticRates(before, after); len(series) != 0 {
		t.Fatalf("different sample ranges yielded a CPU estimate: %+v", series)
	}
	after[1].SampledAt = end
	for i := range after {
		after[i].InstanceID = "new-gateway-process"
	}
	if series := diagnosticRates(before, after); len(series) != 0 {
		t.Fatalf("outside-process counters were joined: %+v", series)
	}
}

func TestWorkerRatesKeepExactDeltasAndOmitMismatchedSamples(t *testing.T) {
	start := time.Unix(100, 0)
	newCounter := func(name, unit, value string) v1.Metric {
		return v1.Metric{Name: name, Scope: "east", Source: "meshnode.worker", Unit: unit, Type: "counter",
			InstanceID: "worker-incarnation", SampledAt: start, Value: value}
	}
	before := []v1.Metric{newCounter("rpc.attempts", "call", "9007199254740993"), newCounter("replica.bytes", "byte", "256"),
		newCounter("ghost.boundary.payload_bytes", "byte", "9007199254740995")}
	rpc, replica := before[0], before[1]
	rpc.Value, rpc.SampledAt = "9007199254740997", start.Add(2*time.Second)
	replica.Value, replica.SampledAt = "1024", start.Add(2*time.Second)
	boundary := before[2]
	boundary.Value, boundary.SampledAt = "9007199254741251", start.Add(2*time.Second)
	rates := diagnosticRates(before, []v1.Metric{rpc, replica, boundary})
	if len(rates) != 3 || rates[0].Name != "rpc.authority.rate" || rates[0].Value != "2" ||
		rates[1].Name != "replica.egress.rate" || rates[1].Value != "384" ||
		rates[2].Name != "ghost.boundary.payload_rate" || rates[2].Value != "128" ||
		rates[0].InstanceID != rpc.InstanceID || rates[1].Unit != "byte/second" || rates[2].Unit != "byte/second" {
		t.Fatalf("unexpected accepted pair: %+v", rates)
	}
	for _, mismatch := range []struct {
		name string
		edit func(*v1.Metric)
	}{
		{"incarnation", func(m *v1.Metric) { m.InstanceID = "new-process" }},
		{"source", func(m *v1.Metric) { m.Source = "other-collector" }},
		{"reset", func(m *v1.Metric) { m.Value = "0" }},
		{"unit", func(m *v1.Metric) { m.Unit = "kilobyte" }},
		{"type", func(m *v1.Metric) { m.Type = "gauge" }},
		{"time", func(m *v1.Metric) { m.SampledAt = start }},
	} {
		t.Run(mismatch.name, func(t *testing.T) {
			sample := rpc
			mismatch.edit(&sample)
			if result := diagnosticRates(before, []v1.Metric{sample}); len(result) != 0 {
				t.Fatalf("mismatched samples yielded a rate: %+v", result)
			}
		})
	}
}

func TestDiagnosticHistoryKeepsTheSampleBudgetWithLargerWorkerGroups(t *testing.T) {
	var series diagnosticSeries
	for i := range diagnosticHistory + 1 {
		frame := make([]v1.Metric, maxDiagnosticSamples)
		frame[0].SampledAt = time.Unix(int64(i), 0)
		series.appendFrame(frame)
	}
	wantFrames := maxDiagnosticHistorySamples / maxDiagnosticSamples
	if len(series.frames) != wantFrames || series.samples != wantFrames*maxDiagnosticSamples ||
		series.frames[0][0].SampledAt.Unix() != int64(diagnosticHistory+1-wantFrames) ||
		series.frames[wantFrames-1][0].SampledAt.Unix() != int64(diagnosticHistory) {
		t.Fatalf("wide diagnostic frames exceeded the scope budget or evicted the wrong frames: %d frames, %d samples",
			len(series.frames), series.samples)
	}
}

func TestDiagnosticHistoryQueryLimitsWindow(t *testing.T) {
	for _, raw := range []string{
		"historyMetric=tick.attempts", "historyWindowSeconds=30", "historyMetric=tick.attempts&historyWindowSeconds=0",
		"historyMetric=tick.attempts&historyWindowSeconds=121", "historyMetric=one&historyMetric=two&historyWindowSeconds=30",
	} {
		query, err := url.ParseQuery(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = diagnosticHistoryQuery(query, true); !errors.Is(err, v1.ErrBadQuery) {
			t.Errorf("accepted invalid history query %q: %v", raw, err)
		}
	}
	query := url.Values{"historyMetric": {"tick.attempts"}, "historyWindowSeconds": {"30"}}
	if name, window, err := diagnosticHistoryQuery(query, true); err != nil || name != "tick.attempts" || window != 30*time.Second {
		t.Fatalf("rejected history selector %q %v %v", name, window, err)
	}
	if _, _, err := diagnosticHistoryQuery(query, false); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("accepted history selector on legacy route: %v", err)
	}
}

func TestRetainedMetricUsesScopeSamplesAndTimeBudget(t *testing.T) {
	now := time.Now()
	frames := [][]v1.Metric{
		{{Name: "real", Type: "counter", SampledAt: now.Add(-31 * time.Second)}},
		{
			{Name: "ignored", Type: "counter", SampledAt: now.Add(-time.Second)},
			{Name: "real", Type: "histogram", SampledAt: now.Add(-time.Second)},
			{Name: "real", Type: "counter", SampledAt: now.Add(-time.Second), InstanceID: "first"},
		},
		{{Name: "real", Type: "counter", SampledAt: now, InstanceID: "second"}},
	}
	samples := retainedMetric(frames, "real", now.Add(-30*time.Second))
	if len(samples) != 2 || samples[0].InstanceID != "second" || samples[1].InstanceID != "first" {
		t.Fatalf("unexpected retained samples: %+v", samples)
	}
	crowded := make([]v1.Metric, maxMetricHistorySamples+1)
	for i := range crowded {
		crowded[i] = v1.Metric{Name: "real", Type: "counter", SampledAt: now}
	}
	if samples := retainedMetric([][]v1.Metric{crowded}, "real", now); len(samples) != maxMetricHistorySamples {
		t.Fatalf("retained history was not bounded: %d", len(samples))
	}
}
