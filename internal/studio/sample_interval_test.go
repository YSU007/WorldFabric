package studio

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestConfiguredViewportCadenceUsesRealRuntimeSamples(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 100, Y: 100}}
	kernel, err := world.New(world.Config{ID: "cadence", Spaces: []world.SpaceConfig{{
		ID: "field", Cell: "origin", Bounds: bounds, ChunkSize: 10, IndexSize: 10,
		TickInterval: 40 * time.Millisecond, EventLimit: 16,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("field")
	id, err := space.Spawn(ctx, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 10, Y: 10}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "cadence")
	if err != nil {
		t.Fatal(err)
	}
	management := httptest.NewServer(v1.Handler(backend))
	defer management.Close()
	upstream, err := v1.NewClient(management.URL, management.Client())
	if err != nil {
		t.Fatal(err)
	}

	ticks := make(chan error, 1)
	go func() {
		var step float64
		ticks <- space.Run(ctx, func(world.TickResult) error {
			step++
			return space.Apply(ctx, entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 10 + step/100, Y: 10}})
		})
	}()
	defer func() {
		cancel()
		if err := <-ticks; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	endOfSample := errors.New("enough samples")
	observe := func(interval time.Duration) time.Duration {
		t.Helper()
		client, closeProbe, err := startLoadStream(ctx, upstream, interval)
		if err != nil {
			t.Fatal(err)
		}
		defer closeProbe()
		caps, err := client.Capabilities(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var baseline, latest time.Time
		var sequence uint64
		var changes int
		var streamID string
		err = client.Stream(ctx, caps, bounds, 1, func(frame v1.Frame, _ int) error {
			if sequence == 0 {
				if frame.Snapshot == nil || len(frame.Snapshot.Entities) != 1 || frame.Snapshot.Entities[0].ID != id {
					return fmt.Errorf("missing actual entity in initial Snapshot: %+v", frame)
				}
				baseline, latest = frame.Snapshot.SampledAt, frame.Snapshot.SampledAt
				streamID, sequence = frame.StreamID, frame.Sequence
				return nil
			}
			if frame.Delta == nil || frame.Base != sequence || frame.Sequence != sequence+1 ||
				frame.StreamID != streamID || !frame.Delta.SampledAt.After(latest) {
				return fmt.Errorf("discontinuous observation: %+v", frame)
			}
			latest, sequence = frame.Delta.SampledAt, frame.Sequence
			if len(frame.Delta.Upsert) == 1 && frame.Delta.Upsert[0].ID == id {
				changes++
			}
			if sequence == 6 {
				return endOfSample
			}
			return nil
		})
		elapsed := latest.Sub(baseline)
		if !errors.Is(err, endOfSample) || changes < 3 || elapsed < 4*interval {
			t.Fatalf("interval %v reported %d changed frames over %v: %v", interval, changes, elapsed, err)
		}
		return elapsed
	}
	fast := observe(150 * time.Millisecond)
	slow := observe(600 * time.Millisecond)
	if slow <= fast {
		t.Fatalf("configured intervals did not separate frame delivery: fast %v, slow %v", fast, slow)
	}
	t.Logf("five continuous Deltas with actual movement: 150 ms interval %v, 600 ms interval %v", fast, slow)
}
