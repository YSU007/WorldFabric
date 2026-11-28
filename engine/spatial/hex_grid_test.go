package spatial

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestHexGridBucketsAndClosedEdges(t *testing.T) {
	grid, err := NewHexGrid(2)
	if err != nil {
		t.Fatal(err)
	}
	for _, bucket := range []axialCoord{{}, {q: -1}, {r: 1}, {q: -3, r: 2}, {q: 2, r: -3}} {
		center := foundation.Vec2{X: 2 * math.Sqrt(3) * (float64(bucket.q) + .5*float64(bucket.r)), Y: 3 * float64(bucket.r)}
		if got := grid.locate(center); !got.bucketed || got.bucket != bucket {
			t.Fatalf("center %v: got bucket %v, want %v", center, got.bucket, bucket)
		}
	}
	for _, test := range []struct {
		q, r float64
		want axialCoord
	}{
		{q: .5, r: .5, want: axialCoord{r: 1}},
		{q: -.5, r: -.5, want: axialCoord{r: -1}},
		{q: .25, r: -.5, want: axialCoord{}},
		{q: 1, r: -.5, want: axialCoord{q: 1}},
	} {
		if got := roundAxial(test.q, test.r); got != test.want {
			t.Fatalf("roundAxial(%v,%v) = %v, want %v", test.q, test.r, got, test.want)
		}
	}
	// Points immediately on either side of a negative hex edge, with enough
	// other points to exercise bucket probing for the closed range below.
	edge := -math.Sqrt(3)
	for i, x := range []float64{math.Nextafter(edge, math.Inf(-1)), edge, math.Nextafter(edge, math.Inf(1))} {
		if err := grid.Insert(foundation.EntityID(i+1), foundation.Vec2{X: x, Y: math.Copysign(0, -1)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 64 {
		if err := grid.Insert(foundation.EntityID(i+4), foundation.Vec2{X: float64(i), Y: 100}); err != nil {
			t.Fatal(err)
		}
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: edge}, Max: foundation.Vec2{X: math.Nextafter(edge, math.Inf(1))}}
	got := grid.Query([]foundation.EntityID{99}, bounds)
	slices.Sort(got[1:])
	if !slices.Equal(got, []foundation.EntityID{99, 2, 3}) {
		t.Fatalf("closed query at negative hex edge = %v", got)
	}
	if got := grid.Query(got[:1], foundation.Bounds{Min: bounds.Max, Max: bounds.Min}); !slices.Equal(got, []foundation.EntityID{99}) {
		t.Fatalf("invalid bounds appended IDs: %v", got)
	}
}

func TestHexGridAxialLimitDoesNotLoseOutliers(t *testing.T) {
	grid, err := NewHexGrid(1)
	if err != nil {
		t.Fatal(err)
	}
	edge := foundation.Vec2{X: -maxHexScaledCoordinate, Y: maxHexScaledCoordinate}
	outlier := edge
	outlier.X = math.Nextafter(edge.X, math.Inf(-1))
	positions := []foundation.Vec2{edge, outlier}
	for i := range 64 {
		positions = append(positions, foundation.Vec2{X: float64(i)})
	}
	for i, pos := range positions {
		if err := grid.Insert(foundation.EntityID(i+1), pos); err != nil {
			t.Fatal(err)
		}
	}
	if !grid.points[1].bucketed || grid.points[2].bucketed {
		t.Fatal("the immediate neighbor of the axial limit was not an outlier")
	}
	if got := grid.Query(nil, foundation.Bounds{Min: edge, Max: edge}); !slices.Equal(got, []foundation.EntityID{1}) {
		t.Fatalf("point query at axial limit = %v", got)
	}
	got := grid.Query(nil, foundation.Bounds{Min: outlier, Max: edge})
	slices.Sort(got)
	if !slices.Equal(got, []foundation.EntityID{1, 2}) {
		t.Fatalf("closed range straddling axial limit = %v", got)
	}
}

func TestHexGridFiniteOutliersAndMutationErrors(t *testing.T) {
	for _, invalid := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		if _, err := NewHexGrid(invalid); !errors.Is(err, foundation.ErrCoordinate) {
			t.Fatalf("NewHexGrid(%v) = %v", invalid, err)
		}
	}
	for _, size := range []float64{1, math.SmallestNonzeroFloat64} {
		grid, err := NewHexGrid(size)
		if err != nil {
			t.Fatal(err)
		}
		far := foundation.Vec2{X: math.MaxFloat64, Y: -math.MaxFloat64}
		origin := foundation.Vec2{}
		if err := grid.Insert(1, far); err != nil || grid.points[1].bucketed {
			t.Fatalf("far point was not retained as a finite outlier: %v", err)
		}
		if err := grid.Insert(1, origin); !errors.Is(err, ErrExists) {
			t.Fatalf("duplicate outlier insert = %v", err)
		}
		if err := grid.Move(1, foundation.Vec2{X: math.NaN()}); !errors.Is(err, foundation.ErrCoordinate) {
			t.Fatalf("non-finite move = %v", err)
		}
		if got := grid.Query(nil, foundation.Bounds{Min: far, Max: far}); !slices.Equal(got, []foundation.EntityID{1}) {
			t.Fatalf("outlier point query = %v", got)
		}
		if err := grid.Move(1, origin); err != nil || !grid.points[1].bucketed {
			t.Fatalf("move into axial range = %v", err)
		}
		if got := grid.Query(nil, foundation.Bounds{Min: far, Max: far}); len(got) != 0 {
			t.Fatalf("old outlier remains queryable: %v", got)
		}
		if err := grid.Move(1, far); err != nil || len(grid.buckets) != 0 {
			t.Fatalf("move out of axial range left a bucket: %v", err)
		}
		if err := grid.Remove(1); err != nil {
			t.Fatal(err)
		}
		if err := grid.Remove(1); !errors.Is(err, ErrMissing) {
			t.Fatalf("duplicate outlier removal = %v", err)
		}
	}
}

func TestHexGridRandomMutationQueriesMatchIndependentScan(t *testing.T) {
	for _, seed := range []uint64{11, 23, 47} {
		grid, err := NewHexGrid(7)
		if err != nil {
			t.Fatal(err)
		}
		rng := rand.New(rand.NewPCG(seed, seed*3))
		position := func() foundation.Vec2 {
			return foundation.Vec2{X: float64(rng.IntN(8193)-4096) / 8, Y: float64(rng.IntN(8193)-4096) / 8}
		}
		live := make(map[foundation.EntityID]foundation.Vec2)
		for i := range 512 {
			id, pos := foundation.EntityID(i+1), position()
			if err := grid.Insert(id, pos); err != nil {
				t.Fatal(err)
			}
			live[id] = pos
		}
		for step := range 900 {
			id, pos := foundation.EntityID(rng.IntN(768)+1), position()
			_, present := live[id]
			var want, got error
			switch rng.IntN(3) {
			case 0:
				got = grid.Insert(id, pos)
				if present {
					want = ErrExists
				} else {
					live[id] = pos
				}
			case 1:
				got = grid.Move(id, pos)
				if present {
					live[id] = pos
				} else {
					want = ErrMissing
				}
			case 2:
				got = grid.Remove(id)
				if !present {
					want = ErrMissing
				}
				delete(live, id)
			}
			if !errors.Is(got, want) {
				t.Fatalf("seed %d step %d: mutation = %v, want %v", seed, step, got, want)
			}
			bounds := foundation.Bounds{Min: pos, Max: foundation.Vec2{X: pos.X + 10, Y: pos.Y + 10}}
			if step%7 == 0 {
				bounds = foundation.Bounds{Min: foundation.Vec2{X: -500, Y: -500}, Max: foundation.Vec2{X: 500, Y: 500}}
			} else if edge, ok := live[id]; ok {
				bounds.Min, bounds.Max = edge, foundation.Vec2{X: edge.X + 10, Y: edge.Y + 10}
			}
			var expected []foundation.EntityID
			for id, p := range live {
				if p.X >= bounds.Min.X && p.X <= bounds.Max.X && p.Y >= bounds.Min.Y && p.Y <= bounds.Max.Y {
					expected = append(expected, id)
				}
			}
			actual := grid.Query(nil, bounds)
			slices.Sort(expected)
			slices.Sort(actual)
			if !slices.Equal(actual, expected) {
				t.Fatalf("seed %d step %d: query = %v, want %v", seed, step, actual, expected)
			}
		}
	}
}

func FuzzHexGridClosedRange(f *testing.F) {
	f.Add(1.0, float64(maxHexScaledCoordinate), -float64(maxHexScaledCoordinate), uint8(3))
	f.Add(2.0, -math.Sqrt(3), 0.0, uint8(2))
	f.Add(math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64, uint8(3))
	f.Add(math.MaxFloat64, math.SmallestNonzeroFloat64, 0.0, uint8(0))
	f.Fuzz(func(t *testing.T, size, x, y float64, edges uint8) {
		grid, err := NewHexGrid(size)
		if err != nil || !(foundation.Vec2{X: x, Y: y}).Valid() {
			return
		}
		neighbors := func(axis float64) [3]float64 {
			return [3]float64{
				max(-math.MaxFloat64, math.Nextafter(axis, math.Inf(-1))),
				axis,
				min(math.MaxFloat64, math.Nextafter(axis, math.Inf(1))),
			}
		}
		xs, ys := neighbors(x), neighbors(y)
		bounds := foundation.Bounds{
			Min: foundation.Vec2{X: xs[1-(edges&1)], Y: ys[1-((edges>>1)&1)]},
			Max: foundation.Vec2{X: xs[1+((edges>>2)&1)], Y: ys[1+((edges>>3)&1)]},
		}
		var want []foundation.EntityID
		var id foundation.EntityID
		insert := func(p foundation.Vec2) {
			t.Helper()
			id++
			if err := grid.Insert(id, p); err != nil {
				t.Fatal(err)
			}
			if p.X >= bounds.Min.X && p.X <= bounds.Max.X && p.Y >= bounds.Min.Y && p.Y <= bounds.Max.Y {
				want = append(want, id)
			}
		}
		for _, px := range xs {
			for _, py := range ys {
				insert(foundation.Vec2{X: px, Y: py})
			}
		}
		for i := range 64 {
			insert(foundation.Vec2{X: float64(i), Y: float64(i)})
		}
		got := grid.Query(nil, bounds)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("size=%g bounds=%+v: got %v, want %v", size, bounds, got, want)
		}
	})
}
