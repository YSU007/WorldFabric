package studio

import (
	"context"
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
		series, err := collector.sample(context.Background(), metricScope{"id", "world", "space"}, source)
		if err != nil || len(series) != 1 || series[0][0].Value != "1" {
			t.Fatalf("sample %+v %v", series, err)
		}
	}
	if source.number.Load() != 1 {
		t.Fatal("repeated client read duplicated the runtime request")
	}
	if _, err := collector.sample(context.Background(), metricScope{"different-id", "world", "space"}, source); err != nil || source.number.Load() != 2 {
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
	result := tickRates(before, after)
	if len(result) != 1 || result[0].Name != "tick.success.rate" || result[0].Value != "4" || result[0].Unit != "hertz" {
		t.Fatalf("successful tick rate %+v", result)
	}
	after[0].Value = "1"
	if reset := tickRates(before, after); len(reset) != 0 {
		t.Fatalf("reset counter produced an artificial sample: %+v", reset)
	}
}
