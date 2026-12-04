package meshnode

import (
	"context"
	"fmt"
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

func BenchmarkDurableLocalTick(b *testing.B) {
	for _, count := range []int{16, 128} {
		b.Run(fmt.Sprintf("movers=%d", count), func(b *testing.B) {
			var kv authoritykv.Store = authoritykv.NewMemory()
			if endpoint := os.Getenv("DWE_BENCH_ETCD"); endpoint != "" {
				client, err := authoritykv.NewEtcd([]string{endpoint}, nil)
				if err != nil {
					b.Fatal(err)
				}
				kv = client
			}
			ctx := context.Background()
			n := newTickFixture(b, kv)
			for i := range count {
				spec := entity.Spec{
					Kind: "unit", Position: foundation.Vec2{Y: float64(i)}, Velocity: foundation.Vec2{X: 1},
					Components: map[string]entity.Component{
						"public":  {Public: true, Data: []byte("local tick fixture")},
						"private": {Data: []byte("private timer payload")},
					},
				}
				if _, err := n.store.Create(ctx, n.identity(), spec); err != nil {
					b.Fatal(err)
				}
			}
			if os.Getenv("WF_STUDIO_BENCH_MOTION_EVENTS") == "1" {
				n.EnableLifecycleEvents()
				if !n.EnableMotionLifecycle() {
					b.Fatal("durable timed motion did not enable summaries")
				}
			}
			if os.Getenv("WF_STUDIO_BENCH_MOTION_ENTITY_EVENTS") == "1" {
				n.EnableLifecycleEvents()
				selected := make([]foundation.EntityID, authority.MaxMotionEventEntities)
				for i := range selected {
					selected[i] = foundation.EntityID(i + 1)
				}
				if !n.EnableMotionEntityEvents(selected) {
					b.Fatal("durable motion event selection failed")
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := n.tick(ctx); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			current, err := n.store.Get(ctx, 1)
			if err != nil || current.State.Version != foundation.Version(b.N)+1 || current.State.ViewVersion != current.State.Version {
				b.Fatalf("unexpected motion state: %+v %v", current, err)
			}
		})
	}
}

func newTickFixture(tb testing.TB, kv authoritykv.Store) *Node {
	tb.Helper()
	return newTickFixtureWithWorkIndex(tb, kv, false)
}

func newTickFixtureWithWorkIndex(tb testing.TB, kv authoritykv.Store, scoped bool) *Node {
	tb.Helper()
	return newTickFixtureWithStorage(tb, kv, scoped, false)
}

func newTickFixtureWithStorage(tb testing.TB, kv authoritykv.Store, scoped, compact bool) *Node {
	tb.Helper()
	return newTickFixtureWithPageGuards(tb, kv, scoped, compact, false)
}

func newTickFixtureWithPageGuards(tb testing.TB, kv authoritykv.Store, scoped, compact, pageGuards bool) *Node {
	tb.Helper()
	return newTickFixtureWithPageWire(tb, kv, scoped, compact, pageGuards, false)
}

func newTickFixtureWithPageWire(tb testing.TB, kv authoritykv.Store, scoped, compact, pageGuards, pageV2 bool) *Node {
	tb.Helper()
	return newTickFixtureWithPageWidth(tb, kv, scoped, compact, pageGuards, pageV2, false)
}

func newTickFixtureWithPageWidth(tb testing.TB, kv authoritykv.Store, scoped, compact, pageGuards, pageV2, wide bool) *Node {
	tb.Helper()
	return newTickFixtureWithRoster(tb, kv, scoped, compact, pageGuards, pageV2, wide, false)
}

func newTickFixtureWithRoster(tb testing.TB, kv authoritykv.Store, scoped, compact, pageGuards, pageV2, wide, roster bool) *Node {
	tb.Helper()
	ctx := context.Background()
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: -1e6, Y: -1e6}, Max: foundation.Vec2{X: 1e6, Y: 1e6},
	}
	member := mesh.Member{Node: "motion", Cell: "motion", Incarnation: "motion-1", Endpoint: "http://localhost"}
	owner := []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}
	namespace, err := randomID()
	if err != nil {
		tb.Fatal(err)
	}
	var store *authority.Store
	world := "tick-fixture-" + namespace
	layout := mesh.Topology{Bounds: bounds, Assignments: owner}
	switch {
	case roster:
		store, err = authority.OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, world, layout, nil)
	case wide:
		store, err = authority.OpenStickyMotionPageGuardTopologyV2Wide(ctx, kv, world, layout, nil)
	case pageV2:
		store, err = authority.OpenStickyMotionPageGuardTopologyV2(ctx, kv, world, layout)
	case pageGuards:
		store, err = authority.OpenStickyMotionPageGuardTopology(ctx, kv, world, layout)
	case compact:
		store, err = authority.OpenStickyMotionPageTopology(ctx, kv, world, layout)
	default:
		store, err = authority.New(kv, world)
	}
	if err != nil {
		tb.Fatal(err)
	}
	var workIndex *authority.WorkIndex
	if scoped {
		workIndex, err = store.EnsureRevisionedWorkIndex(ctx)
		if err != nil {
			tb.Fatal(err)
		}
	}
	if err := store.Attach(ctx, member); err != nil {
		tb.Fatal(err)
	}
	var topo mesh.Topology
	if compact {
		topo, err = store.Topology(ctx)
	} else {
		topo, err = store.EnsureTopology(ctx, bounds, owner)
	}
	if err != nil {
		tb.Fatal(err)
	}
	top, err := newTopology(topo)
	if err != nil {
		tb.Fatal(err)
	}
	node := &Node{
		config: mesh.Config{Bounds: bounds, TickInterval: time.Millisecond, DurableStickyOwnership: compact,
			StickyMotionPages: compact, StickyMotionPageGuards: pageGuards, StickyMotionPageWireV2: pageV2, StickyMotionWidePages: wide},
		member: member, store: store, workIndex: workIndex,
		known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(member.Incarnation, 64),
	}
	node.topology.Store(top)
	return node
}
