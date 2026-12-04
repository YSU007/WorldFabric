package studio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

type stabilitySample struct {
	ElapsedMS   int64             `json:"elapsedMs"`
	Goroutines  int               `json:"goroutines"`
	HeapBytes   uint64            `json:"heapBytes"`
	Streams     int               `json:"openStreams"`
	Tick        foundation.TickID `json:"tick,string"`
	Overwritten uint64            `json:"overwrittenEvents"`
	Frames      int               `json:"frames"`
}

func TestStudioObservationStability(t *testing.T) {
	raw := os.Getenv("WF_STUDIO_STABILITY_SECONDS")
	if raw == "" {
		t.Skip("run make studio-stability to enable the sustained loopback workload")
	}
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds < 15 || seconds > 1800 {
		t.Fatalf("WF_STUDIO_STABILITY_SECONDS must be 15 through 1800")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 256, Y: 256}}
	kernel, err := world.New(world.Config{ID: "stability-world", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "observe", Cell: "stability-cell", Bounds: bounds, ChunkSize: 16, IndexSize: 8,
		TickInterval: 50 * time.Millisecond, EventLimit: 16,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("observe")
	units := make([]foundation.EntityID, 100)
	for i := range units {
		units[i], err = space.Spawn(ctx, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 20 + float64(i), Y: 32}})
		if err != nil {
			t.Fatal(err)
		}
	}
	backend, err := local.New(kernel, "stability")
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(v1.Handler(backend))
	defer upstream.Close()
	management, err := v1.NewClient(upstream.URL, upstream.Client())
	if err != nil {
		t.Fatal(err)
	}
	studio := New(ctx, management, nil, 250*time.Millisecond)
	endpoint := httptest.NewServer(studio.Handler(http.NotFoundHandler()))
	defer endpoint.Close()
	client := &loadStreamClient{origin: endpoint.URL, client: endpoint.Client()}
	caps, err := client.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	query := v1.EventQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Limit: v1.MaxEventPage}
	early, err := management.Events(ctx, query)
	if err != nil || early.Next.Generation == "" {
		t.Fatalf("initial event cursor unavailable: %+v %v", early.Next, err)
	}
	query.After = early.Next

	var tickCount uint64
	run := make(chan error, 1)
	go func() {
		run <- space.Run(ctx, func(world.TickResult) error {
			tickCount++
			step := .02
			if tickCount%2 == 0 {
				step = -step
			}
			for i, id := range units[:8] {
				err := space.Apply(ctx, entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 20 + float64(i) + step, Y: 32}})
				if err != nil {
					return err
				}
			}
			return nil
		})
	}()
	defer func() {
		cancel()
		if err := <-run; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	capture := func(start time.Time, frames int) stabilitySample {
		t.Helper()
		client.client.CloseIdleConnections()
		upstream.Client().CloseIdleConnections()
		deadline := time.Now().Add(5 * time.Second)
		for len(studio.streams) != 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if len(studio.streams) != 0 {
			t.Fatal("Studio did not release disconnected WebSocket slots")
		}
		probe, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		state, err := space.InspectDiagnostics()
		if err != nil || state.EntityCount != len(units) {
			t.Fatalf("Runtime state changed during stability run: %+v %v", state, err)
		}
		events, err := management.Events(probe, query)
		if err != nil || events.Next.Generation != early.Next.Generation {
			t.Fatalf("event generation changed: %+v %v", events.Next, err)
		}
		expired := events.Overwritten > query.After.Sequence
		if slices.Contains(events.Gap, "overwritten") != expired || len(events.Events) > v1.MaxEventPage {
			t.Fatalf("wrong event cursor status: requested=%d overwritten=%d gap=%v returned=%d",
				query.After.Sequence, events.Overwritten, events.Gap, len(events.Events))
		}
		upstream.Client().CloseIdleConnections()
		runtime.GC()
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		return stabilitySample{ElapsedMS: time.Since(start).Milliseconds(), Goroutines: runtime.NumGoroutine(),
			HeapBytes: memory.HeapAlloc, Streams: len(studio.streams), Tick: state.Tick,
			Overwritten: events.Overwritten, Frames: frames}
	}

	samples := make([]stabilitySample, 0)
	path := os.Getenv("WF_STUDIO_STABILITY_REPORT")
	if path != "" {
		t.Cleanup(func() {
			report := struct {
				Version   string            `json:"version"`
				GoVersion string            `json:"goVersion"`
				Samples   []stabilitySample `json:"samples"`
			}{Version: "v1", GoVersion: runtime.Version(), Samples: samples}
			data, err := json.MarshalIndent(report, "", "  ")
			if err != nil {
				t.Errorf("encode the stability report: %v", err)
				return
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Errorf("write the stability report: %v", err)
			}
		})
	}
	start := time.Now()
	warmup := min(3*time.Second, time.Duration(seconds)*time.Second/4)
	frames, err := stabilityConnections(ctx, client, caps, bounds, warmup)
	if err != nil {
		t.Fatal(err)
	}
	baseline := capture(start, frames)
	samples = append(samples, baseline)
	deadline := start.Add(time.Duration(seconds) * time.Second)
	for remaining := time.Until(deadline); remaining > time.Second; remaining = time.Until(deadline) {
		frames, err := stabilityConnections(ctx, client, caps, bounds, min(remaining, 12*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		sample := capture(start, frames)
		if sample.Tick <= samples[len(samples)-1].Tick {
			t.Fatalf("Runtime tick stopped: %+v", sample)
		}
		samples = append(samples, sample)
	}
	last := samples[len(samples)-1]
	if last.Goroutines > baseline.Goroutines+4 || last.Overwritten <= query.After.Sequence || last.Tick == 0 {
		t.Errorf("stability invariants failed: baseline=%+v final=%+v event buffer=%d", baseline, last, runtimeevents.Capacity)
	}
	t.Logf("observation stability: %d checkpoints, baseline=%+v final=%+v", len(samples), baseline, last)
}

func stabilityConnections(ctx context.Context, client *loadStreamClient, caps v1.Capabilities, bounds foundation.Bounds, duration time.Duration) (int, error) {
	window, stop := context.WithTimeout(ctx, duration)
	defer stop()
	type result struct {
		frames int
		err    error
	}
	const count = 2
	results := make(chan result, count)
	var workers sync.WaitGroup
	for range count {
		workers.Add(1)
		go func() {
			defer workers.Done()
			var frames int
			var generation string
			var previous uint64
			var changes bool
			err := client.Stream(window, caps, bounds, 100, func(frame v1.Frame, _ int) error {
				if generation == "" {
					if frame.Snapshot == nil || frame.StreamID == "" || frame.Sequence != 1 ||
						frame.Snapshot.InstanceID != caps.InstanceID || frame.Snapshot.WorldID != caps.WorldID ||
						len(frame.Snapshot.Entities) != 100 {
						return errors.New("reconnected WebSocket did not receive a scoped initial Snapshot")
					}
					generation = frame.StreamID
				} else {
					if frame.StreamID != generation || frame.Delta == nil || frame.Base != previous || frame.Sequence != previous+1 {
						return errors.New("invalid live Delta sequence")
					}
					changes = changes || len(frame.Delta.Upsert) != 0
				}
				frames++
				previous = frame.Sequence
				return nil
			})
			if errors.Is(err, context.DeadlineExceeded) {
				if frames < 3 || !changes {
					err = fmt.Errorf("observed %d frames without enough Runtime updates", frames)
				} else {
					err = nil
				}
			}
			results <- result{frames: frames, err: err}
		}()
	}
	workers.Wait()
	close(results)
	var frames int
	for sample := range results {
		if sample.err != nil {
			return 0, sample.err
		}
		frames += sample.frames
	}
	return frames, nil
}
