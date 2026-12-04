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

func BenchmarkLocalScheduleAndFire(b *testing.B) {
	for _, tc := range []struct {
		name    string
		capture bool
	}{{"disabled", false}, {"enabled", true}} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			w, err := world.New(world.Config{ID: "bench", CaptureLifecycle: tc.capture, Spaces: []world.SpaceConfig{{
				ID: "s", Cell: "base", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 4, Y: 4}}, ChunkSize: 2, IndexSize: 1,
				TickInterval: time.Millisecond, EventLimit: 8,
			}}})
			if err != nil {
				b.Fatal(err)
			}
			space, _ := w.Space("s")
			start := time.Unix(0, 0)
			local, err := profile.NewLocal(space, start, profile.WithReceiptLimit(b.N+1))
			if err != nil {
				b.Fatal(err)
			}
			id, err := local.Spawn(ctx, entity.Spec{Kind: "npc"})
			if err != nil {
				b.Fatal(err)
			}
			command := entity.Command{Kind: entity.SetComponent, Target: id, Key: "value", Component: entity.Component{Public: true, Data: []byte("active")}}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if err := local.Schedule(ctx, strconv.Itoa(i), start.Add(time.Duration(i+1)*time.Millisecond), command); err != nil {
					b.Fatal(err)
				}
				if err := local.Advance(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
