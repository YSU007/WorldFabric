package studio

import (
	"context"
	"runtime"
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

func TestLoadBenchmarkComparesActualWholeWorldTileReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	config := load.DefaultConfig().WithAggregatePhases()
	config.Consumers, config.DurationMS, config.IntervalMS = 2, 2200, 150
	result, err := RunLoadBenchmark(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	phases := make(map[string]load.Phase, len(result.Phases))
	for _, phase := range result.Phases {
		phases[phase.Mode] = phase
		if phase.Process == nil || phase.Process.GoroutinesBefore <= 0 || phase.Process.GoroutinesAfter <= 0 ||
			phase.Process.AllocatedBytes == 0 || phase.Process.Allocations == 0 ||
			phase.TickSchedulingLag == nil || phase.TickSchedulingLag.Samples != phase.EngineTicks ||
			phase.TickSchedulingLag.P95NS < phase.TickSchedulingLag.P50NS {
			t.Fatalf("missing resource or Tick schedule measurements for %s: %+v", phase.Mode, phase)
		}
		if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
			if phase.Process.CPUTimeNS == nil || *phase.Process.CPUTimeNS <= 0 || phase.Process.LifetimePeakRSS == 0 {
				t.Fatalf("missing native process measurement for %s: %+v", phase.Mode, phase.Process)
			}
		}
	}
	if phases[load.RuntimeOnly].SpatialTileDepth != 0 || phases[load.RuntimeSpatial].SpatialTileDepth != 8 ||
		phases[load.RuntimeSpatial].TileSamples != 0 || phases[load.RuntimeSpatial].JSONBodyBytes != nil {
		t.Fatalf("baseline and index-only runs used a different observation mode: %+v", phases)
	}
	for _, name := range []string{load.ManagementTiles, load.StudioTiles} {
		phase := phases[name]
		if phase.SpatialTileDepth != 8 || phase.EngineTicks == 0 || phase.TileSamples < config.Consumers ||
			phase.JSONBodyBytes == nil || *phase.JSONBodyBytes == 0 ||
			phase.ManagementLatency == nil || phase.ManagementLatency.Samples != phase.TileSamples ||
			phase.ObservedEntities == nil || *phase.ObservedEntities != config.Entities ||
			phase.ViewSamples != 0 || phase.StreamBytes != nil {
			t.Fatalf("wrong statistics for bounded whole-world reads in %s: %+v", name, phase)
		}
	}
	phase := phases[load.StudioTileStream]
	if tile := phase.TileStream; tile == nil || phase.TileSamples != tile.SampleLag.Samples ||
		tile.Snapshots != config.Consumers || tile.Deltas < config.Consumers || tile.PayloadBytesPerSecond == 0 ||
		tile.PayloadBytes == 0 || phase.ViewSamples != 0 || phase.StreamBytes != nil ||
		phase.ObservedEntities == nil || *phase.ObservedEntities != config.Entities {
		t.Fatalf("wrong native aggregate stream samples: %+v", phase)
	}
}

func TestLoadBenchmarkCombinesRealObservationWork(t *testing.T) {
	config := load.DefaultConfig().WithCombinedObservation()
	config.Consumers, config.Observers = 2, 2
	config.DurationMS, config.IntervalMS = 1600, 200
	report, err := RunLoadBenchmark(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	combined := report.Phases[len(report.Phases)-1]
	if combined.Mode != load.StudioCombinedObservation || combined.SpatialTileDepth == 0 ||
		combined.StreamSnapshots < 4 || combined.ViewportReplacements < config.Consumers ||
		combined.TileStream == nil || combined.TileStream.Snapshots != config.Consumers ||
		combined.TileStream.Deltas == 0 || combined.StreamBytes == nil || *combined.StreamBytes == 0 ||
		combined.TileStream.PayloadBytes == 0 || combined.DebugObserver == nil || combined.DebugObserver.Updates < 2 ||
		combined.DebugObserver.Enters == 0 || combined.DebugObserver.Leaves == 0 || combined.RuntimeObservers == nil ||
		combined.RuntimeObservers.Observers != config.Observers || combined.Process == nil || combined.TickSchedulingLag == nil ||
		combined.EngineTicks == 0 {
		t.Fatalf("combined real observation did not complete every workload: %+v", combined)
	}
	t.Logf("viewport replacements=%d WS snapshots=%d tiles=%d AOI configurations=%d", combined.ViewportReplacements,
		combined.StreamSnapshots, combined.TileSamples, combined.DebugObserver.Updates)
}
