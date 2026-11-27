package meshnode

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

// BenchmarkDurableWorkTick measures fixed ticks with a warmed V2 work index.
// Set DWE_BENCH_ETCD to measure native KV requests and Tick stage latency.
func BenchmarkDurableWorkTick(b *testing.B) {
	benchmarkDurableWorkTick(b, 128)
}

func BenchmarkDurableWorkTick85(b *testing.B) {
	benchmarkDurableWorkTick(b, 85)
}

func BenchmarkDurableWorkTick86(b *testing.B) {
	benchmarkDurableWorkTick(b, 86)
}

func benchmarkDurableWorkTick(b *testing.B, active int) {
	const (
		entities  = 1000
		warmTicks = 2
		step      = 125 * time.Millisecond
	)
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	kv, requests := controlledHandoffBackend(b)
	node := newTickFixtureWithWorkIndex(b, kv, true)
	node.config.SimulationMode = simulation.FixedTick
	node.config.TickInterval = step
	initial := make([]authority.Record, 0, entities)
	for i := range entities {
		spec := entity.Spec{
			Kind: "unit", Position: foundation.Vec2{Y: float64(i)},
			Components: map[string]entity.Component{
				"public":  {Public: true, Data: []byte("work tick fixture")},
				"private": {Data: []byte("private component")},
			},
		}
		if i < active {
			spec.Velocity.X = 1
		}
		record, err := node.store.Create(ctx, node.identity(), spec)
		if err != nil {
			b.Fatal(err)
		}
		initial = append(initial, record)
	}
	for i := range warmTicks {
		if err := node.tick(ctx); err != nil {
			b.Fatalf("warm-up tick %d: %v", i, err)
		}
	}

	requestsBefore := requests.Load()
	sampleBefore := node.load.tickStages[tickStageSample].nanos.Load()
	motionBefore := node.load.tickStages[tickStageMotionBatch].nanos.Load()
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	for i := range b.N {
		if err := node.tick(ctx); err != nil {
			b.Fatalf("measured tick %d: %v", i, err)
		}
	}
	b.StopTimer()
	if _, native := kv.(*authoritykv.Etcd); native {
		b.ReportMetric(float64(requests.Load()-requestsBefore)/float64(b.N), "kv_http/op")
	}
	b.ReportMetric(float64(node.load.tickStages[tickStageSample].nanos.Load()-sampleBefore)/float64(b.N), "sample_ns/op")
	b.ReportMetric(float64(node.load.tickStages[tickStageMotionBatch].nanos.Load()-motionBefore)/float64(b.N), "motion_ns/op")

	rows, err := node.store.List(ctx)
	if err != nil || len(rows) != len(initial) {
		b.Fatalf("canonical entity count: got %d, want %d, error %v", len(rows), len(initial), err)
	}
	if projected := node.localReplicas(node.config.Bounds); len(projected) != len(initial) {
		b.Fatalf("projected entity count: got %d, want %d", len(projected), len(initial))
	}
	totalTicks := warmTicks + b.N
	for i, row := range rows {
		before := initial[i]
		if row.Deleted || row.Authority != before.Authority || row.Fencing != before.Fencing ||
			row.State.Velocity != before.State.Velocity || row.Migration != nil {
			b.Fatalf("entity %d lost authority or velocity: %+v", before.Authority.Entity, row)
		}
		wantPosition, wantVersion, wantViewVersion := before.State.Position, before.State.Version, before.State.ViewVersion
		if i < active {
			wantPosition.X += float64(totalTicks) * step.Seconds()
			wantVersion += foundation.Version(totalTicks)
			wantViewVersion += foundation.Version(totalTicks)
		} else if row.Revision != before.Revision {
			b.Fatalf("cold entity %d was rewritten: revision %d to %d", before.Authority.Entity, before.Revision, row.Revision)
		}
		if row.State.Position != wantPosition || row.State.Version != wantVersion || row.State.ViewVersion != wantViewVersion {
			b.Fatalf("entity %d state after %d ticks: position %+v, version %d, view version %d",
				row.Authority.Entity, totalTicks, row.State.Position, row.State.Version, row.State.ViewVersion)
		}
	}
}
