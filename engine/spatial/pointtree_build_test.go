package spatial

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestPointMedianMatchesSortedRank(t *testing.T) {
	for _, size := range []int{1, 16, 17, 128, 1024} {
		for _, distribution := range []string{"ordered", "descending", "coincident", "organ-pipe", "random"} {
			t.Run(fmt.Sprintf("%s/%d", distribution, size), func(t *testing.T) {
				nodes := make([]pointNode, size)
				rng := rand.New(rand.NewSource(47))
				for i := range nodes {
					var position foundation.Vec2
					switch distribution {
					case "ordered":
						position.X, position.Y = float64(i), float64(i)
					case "descending":
						position.X, position.Y = float64(size-i), float64(size-i)
					case "organ-pipe":
						position.X = float64(min(i, size-1-i))
						position.Y = position.X
					case "random":
						position.X, position.Y = float64(rng.Intn(7)), float64(rng.Intn(13))
					}
					nodes[i].Point = Point{ID: foundation.EntityID(i + 1), Position: position}
				}
				for _, compare := range []func(pointNode, pointNode) int{comparePointX, comparePointY} {
					got, want := slices.Clone(nodes), slices.Clone(nodes)
					rank := size / 2
					slices.SortFunc(want, compare)
					selectPointMedian(got, rank, compare)
					if got[rank] != want[rank] {
						t.Fatalf("middle = %+v, want %+v", got[rank], want[rank])
					}
					for i, node := range got {
						switch ordering := compare(node, got[rank]); {
						case i < rank && ordering >= 0, i > rank && ordering <= 0:
							t.Fatalf("node %d = %+v lies on the wrong side of %+v", i, node, got[rank])
						}
					}
				}
			})
		}
	}
}
