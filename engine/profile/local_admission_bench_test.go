package profile_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
)

func BenchmarkLocalCommandAdmission(b *testing.B) {
	for _, capture := range []bool{false, true} {
		b.Run("capture="+strconv.FormatBool(capture), func(b *testing.B) {
			ctx := context.Background()
			kernel, err := world.New(world.Config{ID: "benchmark", CaptureLifecycle: capture, Spaces: []world.SpaceConfig{{
				ID: "space", Cell: "cell", Bounds: testBounds, ChunkSize: 4, IndexSize: 4,
				TickInterval: 100 * time.Millisecond, EventLimit: 8,
			}}})
			if err != nil {
				b.Fatal(err)
			}
			space, _ := kernel.Space("space")
			id, err := space.Spawn(ctx, entity.Spec{Kind: "actor"})
			if err != nil {
				b.Fatal(err)
			}
			ids := make([]string, 512)
			for i := range ids {
				ids[i] = "bench-" + strconv.Itoa(i)
			}
			var local *profile.Local
			command := entity.Command{Kind: entity.SetVelocity, Target: id}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if i%len(ids) == 0 {
					b.StopTimer()
					local, err = profile.NewLocal(space, time.Time{}, profile.WithReceiptLimit(len(ids)))
					if err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
				command.Vector = foundation.Vec2{X: float64(1 + i%2)}
				if err := local.Apply(ctx, ids[i%len(ids)], command); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			state, ok := space.Snapshot(id)
			if !ok || state.Version != foundation.Version(b.N+1) || state.Velocity != command.Vector {
				b.Fatalf("unexpected authoritative result %+v", state)
			}
		})
	}
}
