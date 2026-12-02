package spatial

import (
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestGridLifecycle(t *testing.T) {
	g, _ := NewGrid(10)
	point := foundation.Vec2{X: -10}
	bounds := foundation.Bounds{Min: point, Max: point}
	if err := g.Insert(1, point); err != nil {
		t.Fatal(err)
	}
	if err := g.Insert(1, point); !errors.Is(err, ErrExists) {
		t.Fatalf("duplicate insert: %v", err)
	}
	if got := g.Query([]foundation.EntityID{9}, bounds); !slices.Equal(got, []foundation.EntityID{9, 1}) {
		t.Fatalf("point query: %v", got)
	}
	if err := g.Move(1, foundation.Vec2{X: math.NaN()}); err == nil {
		t.Fatal("invalid move accepted")
	}
	if got := g.Query(nil, bounds); len(got) != 1 {
		t.Fatalf("invalid move changed index: %v", got)
	}
	if err := g.Move(1, foundation.Vec2{}); err != nil {
		t.Fatal(err)
	}
	if got := g.Query(nil, bounds); len(got) != 0 {
		t.Fatalf("old bucket still contains entity: %v", got)
	}
	if err := g.Remove(1); err != nil {
		t.Fatal(err)
	}
	if err := g.Remove(1); !errors.Is(err, ErrMissing) {
		t.Fatalf("duplicate removal: %v", err)
	}
}

func FuzzGridQuery(f *testing.F) {
	f.Add([]byte{0, 0, 16, 32, 240, 248, 16, 32}, int16(-20), int16(-10), int16(20), int16(20))
	f.Add([]byte{255, 0, 127, 127, 0, 8}, int16(-1), int16(-1), int16(0), int16(1))
	f.Fuzz(func(t *testing.T, positions []byte, x1, y1, x2, y2 int16) {
		g, _ := NewGrid(2)
		bounds := foundation.Bounds{
			Min: foundation.Vec2{X: float64(min(x1, x2)) / 8, Y: float64(min(y1, y2)) / 8},
			Max: foundation.Vec2{X: float64(max(x1, x2)) / 8, Y: float64(max(y1, y2)) / 8},
		}
		var want []foundation.EntityID
		for i := 0; i+1 < min(len(positions), 512); i += 2 {
			id := foundation.EntityID(i/2 + 1)
			p := foundation.Vec2{X: float64(int8(positions[i])) / 8, Y: float64(int8(positions[i+1])) / 8}
			if err := g.Insert(id, p); err != nil {
				t.Fatal(err)
			}
			// Reference scan uses scalar interval comparisons.
			if p.X >= bounds.Min.X && p.X <= bounds.Max.X && p.Y >= bounds.Min.Y && p.Y <= bounds.Max.Y {
				want = append(want, id)
			}
		}
		got := g.Query(nil, bounds)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("query = %v, reference = %v", got, want)
		}
	})
}

func BenchmarkGridQuery(b *testing.B) {
	g, err := NewGrid(8)
	if err != nil {
		b.Fatal(err)
	}
	benchmarkIndexQuery(b, g)
}

func BenchmarkHexGridQuery(b *testing.B) {
	g, err := NewHexGrid(8)
	if err != nil {
		b.Fatal(err)
	}
	benchmarkIndexQuery(b, g)
}

func benchmarkIndexQuery(b *testing.B, g Index) {
	b.Helper()
	for i := range 10000 {
		if err := g.Insert(foundation.EntityID(i+1), foundation.Vec2{X: float64(i % 100), Y: float64(i / 100)}); err != nil {
			b.Fatal(err)
		}
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: 32, Y: 32}, Max: foundation.Vec2{X: 48, Y: 48}}
	dst := make([]foundation.EntityID, 0, 289)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = g.Query(dst[:0], bounds)
		if len(dst) != 289 {
			b.Fatal(len(dst))
		}
	}
}

func TestGridQueryBucketsDeduplicatesAndBoundsTheUnion(t *testing.T) {
	g, err := NewGrid(4)
	if err != nil {
		t.Fatal(err)
	}
	for i, x := range []float64{-7, -5, 0, 1, 12, 20, 24, 28, 32, 36} {
		if err := g.Insert(foundation.EntityID(i+1), foundation.Vec2{X: x}); err != nil {
			t.Fatal(err)
		}
	}
	point := func(x float64) foundation.Bounds {
		p := foundation.Vec2{X: x}
		return foundation.Bounds{Min: p, Max: p}
	}
	before := []foundation.EntityID{99}
	ids, ok := g.QueryBuckets(before, point(-8), point(-6), point(0), point(12))
	slices.Sort(ids[1:])
	if !ok || !slices.Equal(ids, []foundation.EntityID{99, 1, 2, 3, 4, 5}) {
		t.Fatalf("candidate union %v, usable %t", ids, ok)
	}
	wide := foundation.Bounds{Min: point(-8).Min, Max: point(12).Max}
	if ids, ok := g.QueryBuckets(before, point(0), wide); ok || !slices.Equal(ids, before) {
		t.Fatalf("over-budget query changed its input: %v, usable %t", ids, ok)
	}
	if ids, ok := g.QueryBuckets(before, point(math.MaxFloat64)); ok || !slices.Equal(ids, before) {
		t.Fatalf("unmappable query changed its input: %v, usable %t", ids, ok)
	}
}
