package movement

import (
	"errors"
	"math"
	"math/big"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

var barrierTestWorld = box(-10, -10, 10, 10)

func box(minX, minY, maxX, maxY float64) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: minX, Y: minY}, Max: foundation.Vec2{X: maxX, Y: maxY},
	}
}

func TestBarriersValidateAndReturnAnIndependentCanonicalSet(t *testing.T) {
	earlier := box(-2, -3, -1, -1)
	sharedMinimum := box(0, 0, 1, 2)
	later := box(0, 0, 2, 1)
	boundary := box(0, 9, 2, 10)
	signed := later
	signed.Min.X = math.Copysign(0, -1)
	input := []foundation.Bounds{later, boundary, sharedMinimum, signed, earlier}
	b, err := NewBarriers(barrierTestWorld, input)
	if err != nil {
		t.Fatal(err)
	}
	want := []foundation.Bounds{earlier, sharedMinimum, later, boundary}
	snapshot := b.Bounds()
	if !slices.Equal(snapshot, want) || math.Signbit(snapshot[2].Min.X) {
		t.Fatalf("noncanonical barrier set: %+v", snapshot)
	}
	input[4] = foundation.Bounds{}
	snapshot[0] = foundation.Bounds{}
	if !slices.Equal(b.Bounds(), want) || !b.Blocks(foundation.Vec2{X: -3, Y: -2}, foundation.Vec2{X: 0, Y: -2}) {
		t.Fatal("a caller modified the active barriers")
	}
	empty, err := NewBarriers(barrierTestWorld, nil)
	if err != nil || len(empty.Bounds()) != 0 || empty.Blocks(foundation.Vec2{}, foundation.Vec2{X: 1}) {
		t.Fatalf("unexpected empty barriers: %+v %v", empty, err)
	}

	tooMany := make([]foundation.Bounds, MaxBarriers+1)
	for i := range tooMany {
		tooMany[i] = later
	}
	if boundaryCount, err := NewBarriers(barrierTestWorld, tooMany[:MaxBarriers]); err != nil || len(boundaryCount.Bounds()) != 1 {
		t.Fatalf("maximum barrier count did not deduplicate: %v", err)
	}
	for _, blockers := range [][]foundation.Bounds{
		{box(0, 0, 0, 1)}, {box(1, 0, 2, 0)}, {box(3, 1, 2, 2)},
		{box(0, 0, 11, 1)}, {box(math.NaN(), 0, 1, 1)}, {box(0, 0, 1, math.Inf(1))}, tooMany,
	} {
		if _, err := NewBarriers(barrierTestWorld, blockers); !errors.Is(err, ErrBarriers) {
			t.Fatalf("invalid barriers unexpectedly accepted: %v", err)
		}
	}
	if _, err := NewBarriers(box(0, 0, 1, 0), nil); !errors.Is(err, ErrBarriers) {
		t.Fatalf("flat world unexpectedly accepted: %v", err)
	}
}

func TestBarriersBlockSweptSegmentsAndAllowDepartureFromSurface(t *testing.T) {
	b, err := NewBarriers(barrierTestWorld, []foundation.Bounds{box(0, 0, 2, 2)})
	if err != nil {
		t.Fatal(err)
	}
	for _, sample := range []struct {
		name                   string
		fromX, fromY, toX, toY float64
		want                   bool
	}{
		{"tunnel", -4, 1, 4, 1, true},
		{"tunnel in reverse", 4, 1, -4, 1, true},
		{"diagonal bounds overlap but segment misses", -1, 1, 1, 5, false},
		{"exact corner tangent", -1, 1, 1, 3, true},
		{"nearest representable gap", -1, 1, 1, math.Nextafter(3, 4), false},
		{"nearest representable crossing", -1, 1, 1, math.Nextafter(3, 2), true},
		{"outside by one float", 0, math.Nextafter(2, 3), 3, math.Nextafter(2, 3), false},
		{"endpoint on corner", -1, -1, 0, 0, true},
		{"away from a face", 1, 0, 1, -1, false},
		{"away from a corner on one axis", 0, 0, -1, 1, false},
		{"away from the other face", 2, 1, 3, 1, false},
		{"along an edge", 0, 0, 3, 0, true},
		{"enters from surface", 0, 1, 1, 1, true},
		{"already inside", 1, 1, 3, 1, true},
		{"point inside", 1, 1, 1, 1, true},
		{"point at surface", 0, 1, 0, 1, true},
		{"nonfinite segment", math.NaN(), 1, 3, 1, true},
	} {
		t.Run(sample.name, func(t *testing.T) {
			from, to := foundation.Vec2{X: sample.fromX, Y: sample.fromY}, foundation.Vec2{X: sample.toX, Y: sample.toY}
			if got := b.Blocks(from, to); got != sample.want {
				t.Fatalf("Blocks(%v, %v) = %t, want %t", from, to, got, sample.want)
			}
		})
	}
}

func TestBarriersKeepTinyGapsAtExceptionalScales(t *testing.T) {
	const huge = math.MaxFloat64
	const tiny = math.SmallestNonzeroFloat64
	extremeWorld := box(-huge, -huge, huge, huge)
	for _, sample := range []struct {
		bounds foundation.Bounds
		scale  float64
		want   bool
	}{
		{box(0, 1, 1, 2), huge, true},
		{box(0, math.Nextafter(1, 2), 1, 2), huge, false},
		{box(0, 0, tiny, tiny), huge, true},
		{box(0, 2*tiny, tiny, 3*tiny), huge, false},
		{box(0, tiny, tiny, 2*tiny), 1, true},
		{box(0, 2*tiny, tiny, 3*tiny), 1, false},
	} {
		b, err := NewBarriers(extremeWorld, []foundation.Bounds{sample.bounds})
		if err != nil {
			t.Fatal(err)
		}
		from := foundation.Vec2{X: -sample.scale, Y: -sample.scale}
		to := foundation.Vec2{X: sample.scale, Y: sample.scale}
		if got, reversed := b.Blocks(from, to), b.Blocks(to, from); got != sample.want || reversed != sample.want {
			t.Fatalf("%v at scale %g: forward=%t backward=%t, want %t", sample.bounds, sample.scale, got, reversed, sample.want)
		}
	}
}

func FuzzBarriersAgreeWithExactEdges(f *testing.F) {
	f.Add(0.0, 0.0, 1.0, 1.0, -1.0, 1.0, 1.0, -1.0)
	f.Add(0.0, 0.0, 1.0, 1.0, -1.0, 1.0, 1.0, -math.Nextafter(1.0, 2.0))
	f.Add(0.0, 0.0, 1.0, 1.0, 0.0, 1.0, -1.0, 0.0)
	f.Add(0.0, math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64, 1.0, -math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64, math.MaxFloat64)
	f.Fuzz(func(t *testing.T, minX, minY, maxX, maxY, fromX, fromY, toX, toY float64) {
		blocker := box(minX, minY, maxX, maxY)
		from, to := foundation.Vec2{X: fromX, Y: fromY}, foundation.Vec2{X: toX, Y: toY}
		barriers, err := NewBarriers(box(-math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64, math.MaxFloat64), []foundation.Bounds{blocker})
		if err != nil || !from.Valid() || !to.Valid() {
			return
		}
		if got, want := barriers.Blocks(from, to), exactSegmentTouchesBox(from, to, blocker); got != want {
			t.Fatalf("%v to %v against %v: got %t, exact edges=%t", from, to, blocker, got, want)
		}
	})
}

// Check endpoints and each rectangle edge independently of the production
// slab time interval comparisons.
func exactSegmentTouchesBox(from, to foundation.Vec2, b foundation.Bounds) bool {
	if b.Contains(to) {
		return true
	}
	if b.Contains(from) {
		return !(from.X == b.Min.X && to.X < from.X ||
			from.X == b.Max.X && to.X > from.X ||
			from.Y == b.Min.Y && to.Y < from.Y ||
			from.Y == b.Max.Y && to.Y > from.Y)
	}
	checkEdge := func(start, end, otherStart, otherEnd, wall, low, high float64) bool {
		if start == end {
			return false
		}
		exact := func(value float64) *big.Rat { return new(big.Rat).SetFloat64(value) }
		input, delta := exact(start), exact(end)
		delta.Sub(delta, input)
		time := exact(wall)
		time.Sub(time, input).Quo(time, delta)
		if time.Sign() <= 0 || time.Cmp(big.NewRat(1, 1)) > 0 {
			return false
		}
		other, step := exact(otherStart), exact(otherEnd)
		other.Add(other, step.Sub(step, other).Mul(step, time))
		return other.Cmp(exact(low)) >= 0 && other.Cmp(exact(high)) <= 0
	}
	return checkEdge(from.X, to.X, from.Y, to.Y, b.Min.X, b.Min.Y, b.Max.Y) ||
		checkEdge(from.X, to.X, from.Y, to.Y, b.Max.X, b.Min.Y, b.Max.Y) ||
		checkEdge(from.Y, to.Y, from.X, to.X, b.Min.Y, b.Min.X, b.Max.X) ||
		checkEdge(from.Y, to.Y, from.X, to.X, b.Max.Y, b.Min.X, b.Max.X)
}
