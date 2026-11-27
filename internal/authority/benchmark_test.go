package authority

import (
	"context"
	"strconv"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkFencedHandoff(b *testing.B) {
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
	if current.Authority.Epoch != foundation.Epoch(b.N)+1 {
		b.Fatal(current.Authority)
	}
}
