package authority

import (
	"context"
	"strconv"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkFencedHandoff(b *testing.B) {
	benchmarkFencedHandoff(b, false, false)
}

func BenchmarkFencedHandoffEvents(b *testing.B) {
	benchmarkFencedHandoff(b, true, false)
}

func BenchmarkFencedHandoffStorageTiming(b *testing.B) {
	benchmarkFencedHandoff(b, false, true)
}

func benchmarkFencedHandoff(b *testing.B, capture, measureStorage bool) {
	ctx := context.Background()
	store, err := New(authoritykv.NewMemory(), "bench")
	if err != nil {
		b.Fatal(err)
	}
	members := [2]mesh.Member{
		{Node: "west", Cell: "west", Incarnation: "west-1", Endpoint: "http://localhost:10001"},
		{Node: "east", Cell: "east", Incarnation: "east-1", Endpoint: "http://localhost:10002"},
	}
	for _, member := range members {
		if err := store.Attach(ctx, member); err != nil {
			b.Fatal(err)
		}
	}
	current, err := store.Create(ctx, memberIdentity(members[0]), entity.Spec{Kind: "unit"})
	if err != nil {
		b.Fatal(err)
	}
	var events *runtimeevents.Journal
	if capture {
		events = store.EnableLifecycleEvents()
	}
	if measureStorage {
		store.EnableStorageTiming()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		src, dest := members[i%2], members[(i+1)%2]
		id := strconv.Itoa(i)
		state := current.State
		state.Position = foundation.Vec2{X: float64((i + 1) % 2)}
		state.Version++
		state.ViewVersion++
		current, err = store.Begin(ctx, memberIdentity(src), current, Migration{
			ID: id, Target: memberIdentity(dest), TargetCell: dest.Cell,
			GeometryVersion: 1, Destination: state,
		})
		if err != nil {
			b.Fatal(err)
		}
		for _, step := range [...]Stage{Frozen, Transferring, TargetReady, Committing, Committed, Forwarding} {
			actor := src
			if step == TargetReady || step == Forwarding {
				actor = dest
			}
			current, err = store.Advance(ctx, memberIdentity(actor), current.Authority.Entity, id, step)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	if capture {
		page := events.Read(runtimeevents.Cursor{}, runtimeevents.MaxPage, runtimeevents.Filter{})
		if len(page.Events) == 0 || page.Next.Dropped != 0 || page.Overwritten+uint64(min(b.N*7, runtimeevents.Capacity)) != uint64(b.N)*7 {
			b.Fatalf("unexpected event retention: %+v", page)
		}
	}
	if measureStorage {
		sample, ready := store.StorageTiming()
		if !ready || sample.Completed < uint64(b.N) || sample.LatestNS == 0 || sample.Failed != 0 {
			b.Fatalf("incomplete storage measurement: %+v", sample)
		}
	}
	if current.Authority.Epoch != foundation.Epoch(b.N)+1 {
		b.Fatal(current.Authority)
	}
}
