package local_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
)

func BenchmarkWorldPopulationAcrossSpaces(b *testing.B) {
	for _, count := range []int{1_000, 10_000, 100_000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			ctx := context.Background()
			ids := []foundation.SpaceID{"east", "west"}
			spaces := make([]world.SpaceConfig, 0, len(ids))
			for _, id := range ids {
				spaces = append(spaces, world.SpaceConfig{ID: id, Cell: foundation.CellID(id), Bounds: foundation.Bounds{
					Min: foundation.Vec2{X: -512, Y: -512}, Max: foundation.Vec2{X: 512, Y: 512},
				}, ChunkSize: 16, IndexSize: 8, TickInterval: time.Second, EventLimit: 4})
			}
			kernel, err := world.New(world.Config{ID: "benchmark-overview", Spaces: spaces})
			if err != nil {
				b.Fatal(err)
			}
			for _, id := range ids {
				space, _ := kernel.Space(id)
				for i := 0; i < count/len(ids); i++ {
					_, err := space.Spawn(ctx, entity.Spec{Kind: "fixture", Position: foundation.Vec2{
						X: float64(i%512 - 256), Y: float64(i/512 - 50),
					}})
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			backend, err := local.New(kernel, "benchmark")
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				report, err := backend.WorldOverview(ctx, kernel.ID())
				if err != nil || report.KnownCount != uint64(count) || len(report.Spaces) != len(ids) {
					b.Fatalf("incorrect Runtime population: %+v %v", report, err)
				}
			}
		})
	}
}
