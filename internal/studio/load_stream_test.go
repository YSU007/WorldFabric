package studio

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/scenario/load"
)

func TestLoadBenchmarkMeasuresActualStudioWebSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	config := load.DefaultConfig()
	config.DurationMS = 1000
	config.Consumers = 2
	result, err := RunLoadBenchmark(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Phases) != 5 || len(result.Limitations) != 0 {
		t.Fatalf("unexpected comparison phases: %+v", result)
	}
	idle, view := result.Phases[3], result.Phases[4]
	if idle.Mode != load.StudioIdle || idle.ViewSamples != 0 || idle.StreamBytes != nil ||
		view.Mode != load.StudioStream || view.ViewSamples < config.Consumers || view.StreamBytes == nil ||
		*view.StreamBytes == 0 || view.ObservedEntities == nil || *view.ObservedEntities != config.Visible ||
		view.StreamBytesPerSecond == nil || *view.StreamBytesPerSecond == 0 ||
		view.StreamSnapshots != config.Consumers || view.StreamDeltas == 0 ||
		view.StreamSnapshots+view.StreamDeltas != view.ViewSamples || view.StreamLag == nil || view.StreamLag.Samples != view.ViewSamples || view.StreamLag.P95NS <= 0 {
		t.Fatalf("missing validated Studio metrics: idle=%+v stream=%+v", idle, view)
	}
}
