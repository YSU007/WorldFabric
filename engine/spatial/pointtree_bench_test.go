package spatial

import (
	"fmt"
	"math/rand"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func BenchmarkNewPointTree(b *testing.B) {
	for _, size := range []int{100_000, 1_000_000} {
		for _, distribution := range []string{"uniform", "repeated-grid"} {
			b.Run(fmt.Sprintf("%s/%d", distribution, size), func(b *testing.B) {
				points := make([]Point, size)
				random := rand.New(rand.NewSource(42))
				for i := range points {
					position := foundation.Vec2{X: random.Float64() * 4096, Y: random.Float64() * 4096}
					if distribution == "repeated-grid" {
						position = foundation.Vec2{X: float64(random.Intn(32)), Y: float64(random.Intn(32))}
					}
					points[i] = Point{ID: foundation.EntityID(i + 1), Position: position}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := NewPointTree(points); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
