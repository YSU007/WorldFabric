package meshnode

import (
	"context"
	"math"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkStudioStickyMotionCapture(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("set DWE_BENCH_ETCD to a dedicated native etcd")
	}
	ctx := context.Background()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		b.Fatal(err)
	}
	namespace, err := randomID()
	if err != nil {
		b.Fatal(err)
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -1000, Y: -1000}, Max: foundation.Vec2{X: 1000, Y: 1000}}
	west := mesh.Member{Node: "west", Cell: "west", Incarnation: "bench-west", Endpoint: "http://localhost"}
	layout := mesh.Topology{Bounds: bounds, Assignments: []mesh.Assignment{
		{Node: "west", Cell: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
		{Node: "east", Cell: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
	}}
	store, err := authority.OpenStickyMotionPageTopology(ctx, kv, "studio-motion-benchmark-"+namespace, layout)
	if err != nil {
		b.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if err := store.Attach(ctx, west); err != nil {
		b.Fatal(err)
	}
	assigned, err := store.Topology(ctx)
	if err != nil {
		b.Fatal(err)
	}
	topology, err := newTopology(assigned)
	if err != nil {
		b.Fatal(err)
	}
	const step = time.Millisecond
	node := &Node{
		config: mesh.Config{Bounds: bounds, TickInterval: step, DurableStickyOwnership: true,
			StickyMotionPages: true, ScopedWorkIndex: true, RevisionedWorkIndex: true},
		member: west, store: store, workIndex: index,
		known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(west.Incarnation, 64),
	}
	node.topology.Store(topology)
	if os.Getenv("WF_STUDIO_BENCH_MOTION_EVENTS") == "1" {
		store.EnableLifecycleEvents()
	}
	for i := range 64 {
		if _, err := store.Create(ctx, node.identity(), entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: -64, Y: float64(i)}, Velocity: foundation.Vec2{X: 8},
		}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := node.tick(ctx); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	row, err := store.Get(ctx, 1)
	want := -64 + float64(b.N)*8*step.Seconds()
	if err != nil || math.Abs(row.State.Position.X-want) > 1e-9 || row.State.Version != foundation.Version(b.N+1) ||
		row.Authority.Node != west.Node || row.Authority.Epoch != 1 {
		b.Fatalf("noncanonical output %+v want position %g: %v", row, want, err)
	}
}
