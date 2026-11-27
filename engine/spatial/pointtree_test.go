package spatial

import (
	"math"
	"math/rand"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestPointTreeMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(87))
	points := make([]Point, 1000)
	for i := range points {
		points[i] = Point{ID: foundation.EntityID(i + 1),
			Position: foundation.Vec2{X: float64(rng.Intn(100) - 50), Y: float64(rng.Intn(100) - 50)}}
	}
	tree, err := NewPointTree(points)
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		center := foundation.Vec2{X: float64(rng.Intn(120) - 60), Y: float64(rng.Intn(120) - 60)}
		radius := float64(rng.Intn(60))
		limit := rng.Intn(30) + 1
		filter := func(p Point, _ float64) bool { return p.ID%3 == 0 }
		seed := []Neighbor{{Point: points[0], Distance: -1}}
		got := tree.Nearest(seed, center, radius, limit, filter)
		var want []Neighbor
		for _, point := range points {
			d := math.Hypot(point.Position.X-center.X, point.Position.Y-center.Y)
			if filter(point, d) && d <= radius {
				want = append(want, Neighbor{Point: point, Distance: d})
			}
		}
		slices.SortFunc(want, compareNeighbor)
		want = want[:min(limit, len(want))]
		if got[0] != seed[0] || !slices.Equal(got[1:], want) {
			t.Fatalf("nearest(%+v, %g, %d) = %v, want %v", center, radius, limit, got[1:], want)
		}

		box := foundation.Bounds{
			Min: foundation.Vec2{X: center.X - radius, Y: center.Y - radius},
			Max: foundation.Vec2{X: center.X + radius, Y: center.Y + radius},
		}
		var visited, expected []foundation.EntityID
		tree.Visit(box, func(p Point) bool {
			visited = append(visited, p.ID)
			return true
		})
		for _, point := range points {
			if box.Contains(point.Position) {
				expected = append(expected, point.ID)
			}
		}
		slices.Sort(visited)
		if !slices.Equal(visited, expected) {
			t.Fatalf("range(%+v) = %v, want %v", box, visited, expected)
		}
	}
}

func TestPointTreeCoincidentTie(t *testing.T) {
	tree, err := NewPointTree([]Point{{ID: 4}, {ID: 2}, {ID: 3}, {ID: 1}})
	if err != nil {
		t.Fatal(err)
	}
	want := []Neighbor{{Point: Point{ID: 1}}, {Point: Point{ID: 2}}}
	if got := tree.Nearest(nil, foundation.Vec2{}, 0, 2, nil); !slices.Equal(got, want) {
		t.Fatalf("ties = %+v, want %+v", got, want)
	}
	count := 0
	completed := tree.Visit(foundation.Bounds{}, func(Point) bool {
		count++
		return false
	})
	if completed || count != 1 {
		t.Fatalf("visitor stop = %t, visits = %d", completed, count)
	}
}
