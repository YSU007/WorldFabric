package authority

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkDurableStatePublication(b *testing.B) {
	for _, testCase := range []struct {
		name    string
		capture bool
	}{
		{name: "capture_off"},
		{name: "capture_on", capture: true},
	} {
		b.Run(testCase.name, func(b *testing.B) {
			ctx := context.Background()
			store, err := New(authoritykv.NewMemory(), "bench-state")
			if err != nil {
				b.Fatal(err)
			}
			member := mesh.Member{Node: "west", Cell: "west", Incarnation: "west-1", Endpoint: "http://localhost:10001"}
			if err := store.Attach(ctx, member); err != nil {
				b.Fatal(err)
			}
			owner := memberIdentity(member)
			current, err := store.Create(ctx, owner, entity.Spec{Kind: "unit"})
			if err != nil {
				b.Fatal(err)
			}
			if testCase.capture {
				store.EnableLifecycleEvents()
			}
			initial := current.State.Version
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				next := current.State
				next.Version++
				next.ViewVersion++
				next.Position.X = float64((i%2)+1) / 8
				current, err = store.Commit(ctx, owner, current, Update{State: next})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if current.State.Version != initial+foundation.Version(b.N) {
				b.Fatal("durable version did not advance for each operation")
			}
		})
	}
}
