package workload

import (
	"context"
	"maps"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"
)

func TestMMOParallelKeepsRoundInputsAndObservationState(t *testing.T) {
	for _, tc := range []struct {
		name         string
		distribution string
		observers    int
		movers       int
		batch        bool
	}{
		{"direct-walk", "walk", 11, 7, false},
		{"batched-hotspot", "hotspot", 7, 11, true},
		{"cross-cell", "cross", 11, 7, true},
		{"cross-all-cells", "cross-all", 11, 7, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			config := baseConfig()
			config.Distribution, config.Cells = tc.distribution, 4
			config.Observers, config.Movers, config.BatchAOI = tc.observers, tc.movers, tc.batch
			serial := seededMMO(t, ctx, config)
			config.Parallelism = 4
			parallel := seededMMO(t, ctx, config)
			for round := range config.Samples {
				serial.step(ctx, round)
				parallel.step(ctx, round)
				assertSameMMORound(t, serial, parallel)
			}
			if serial.random.Float64() != parallel.random.Float64() {
				t.Fatal("parallel dispatch consumed a different random sequence")
			}
		})
	}
}

func seededMMO(t *testing.T, ctx context.Context, request Config) *mmoScenario {
	t.Helper()
	config, err := request.prepare()
	if err != nil {
		t.Fatal(err)
	}
	env := environment{
		config: config, origin: time.Unix(0, 0).UTC(), report: new(Report),
		random: rand.New(rand.NewSource(config.Seed)),
	}
	target, err := env.open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.seed(ctx); err != nil {
		t.Fatal(err)
	}
	return target.(*mmoScenario)
}

func assertSameMMORound(t *testing.T, serial, parallel *mmoScenario) {
	t.Helper()
	if serial.work.first != nil || parallel.work.first != nil || serial.report.VisibleItems != parallel.report.VisibleItems {
		t.Fatalf("serial and parallel results differ: errors=(%v,%v) visible=(%d,%d)",
			serial.work.first, parallel.work.first, serial.report.VisibleItems, parallel.report.VisibleItems)
	}
	for i, id := range serial.players {
		before, exists := serial.space.Snapshot(id)
		got, ok := parallel.space.Snapshot(parallel.players[i])
		if !exists || !ok || before.Position != got.Position || before.Velocity != got.Velocity ||
			before.Version != got.Version || before.ViewVersion != got.ViewVersion {
			t.Fatalf("parallel input changed player %d: serial=%+v parallel=%+v", i, before, got)
		}
	}
	for i, previous := range serial.observers {
		if !maps.Equal(previous, parallel.observers[i]) {
			t.Fatalf("parallel observation changed hysteresis state for %d", i)
		}
	}
}

func TestParallelDispatchBoundsInFlightAndStopsOnCancel(t *testing.T) {
	const operations, workers = 19, 4
	for _, interrupted := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		started := make(chan int, operations)
		done := make(chan struct{})
		release := make(chan struct{})
		var inFlight, peak atomic.Int64
		go func() {
			defer close(done)
			runParallelOperations(ctx, operations, workers, func(i int) {
				defer inFlight.Add(-1)
				live := inFlight.Add(1)
				for prior := peak.Load(); live > prior && !peak.CompareAndSwap(prior, live); prior = peak.Load() {
				}
				started <- i
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}()
		for range workers {
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("expected all available operation slots to run concurrently")
			}
		}
		expected := operations
		if interrupted {
			expected = workers
			cancel()
		} else {
			close(release)
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("phase did not join workers")
		}
		cancel()
		if dispatched := workers + len(started); dispatched != expected || peak.Load() != workers || inFlight.Load() != 0 {
			t.Fatalf("dispatch: canceled=%t attempted=%d peak=%d pending=%d", interrupted, dispatched, peak.Load(), inFlight.Load())
		}
	}
}
