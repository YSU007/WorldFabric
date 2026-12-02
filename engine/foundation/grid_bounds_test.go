package foundation

import (
	"errors"
	"math"
	"math/big"
	"math/rand"
	"testing"
)

const testGridIndexLimit int64 = 1 << 52

func TestLocateGridCorrectsRoundedUpperIndex(t *testing.T) {
	size := math.Nextafter(2, 0)
	point := Vec2{X: 0x1p53}
	want := GridCoord{X: testGridIndexLimit}
	if rounded := point.X / size; rounded != float64(testGridIndexLimit+1) {
		t.Fatalf("fixture division = %g, want supported limit plus one", rounded)
	}
	if reference, ok := rationalLocateGrid(point, size); !ok || reference != want {
		t.Fatalf("exact quotient gives %v, valid=%t, want %v", reference, ok, want)
	}
	if got, err := LocateGrid(point, size); got != want || err != nil {
		t.Fatalf("LocateGrid(%v, %g) = %v, %v, want %v", point, size, got, err, want)
	}
	outside := Vec2{X: math.Nextafter(point.X, math.Inf(1))}
	if _, err := LocateGrid(outside, size); !errors.Is(err, ErrCoordinate) {
		t.Fatalf("next representable point beyond supported limit was accepted: %v", err)
	}
}

func TestGridBoundsMatchesExactCellAndAdjacentFloats(t *testing.T) {
	for _, tc := range []struct {
		name string
		cell GridCoord
		size float64
	}{
		{"rounded fractional edges", GridCoord{X: 3, Y: -3}, 0.1},
		{"both sides of zero", GridCoord{X: -1}, 0.3},
		{"exact ordinary edges", GridCoord{X: 12, Y: -14}, 0.125},
		{"integer limits", GridCoord{X: testGridIndexLimit, Y: -testGridIndexLimit}, 16},
		{"rounded limit", GridCoord{X: testGridIndexLimit, Y: -testGridIndexLimit}, math.Nextafter(2, 0)},
		{"single point at integer limits", GridCoord{X: -testGridIndexLimit, Y: testGridIndexLimit}, math.SmallestNonzeroFloat64},
		{"three subnormal spacings", GridCoord{X: -3, Y: 4}, 3 * math.SmallestNonzeroFloat64},
		{"transition to normal", GridCoord{X: -1, Y: 1}, 0x1p-1022},
		{"overflowing outer endpoints", GridCoord{X: 1, Y: -2}, 0.75 * math.MaxFloat64},
		{"singleton at MaxFloat64", GridCoord{X: 1, Y: -1}, math.MaxFloat64},
		{"positive bucket wholly above finite range", GridCoord{X: 2}, math.MaxFloat64},
		{"negative bucket excludes negative MaxFloat64", GridCoord{Y: -2}, math.MaxFloat64},
		{"both axes wholly outside finite range", GridCoord{X: 8, Y: -8}, 0.75 * math.MaxFloat64},
	} {
		t.Run(tc.name, func(t *testing.T) { checkGridBounds(t, tc.cell, tc.size) })
	}
}

func TestGridBoundsRejectsInvalidInputs(t *testing.T) {
	for _, cell := range []GridCoord{{X: testGridIndexLimit + 1}, {Y: -testGridIndexLimit - 1}, {X: math.MinInt64}, {Y: math.MaxInt64}} {
		if _, err := GridBounds(cell, 1); !errors.Is(err, ErrCoordinate) {
			t.Errorf("GridBounds(%v, 1) error = %v", cell, err)
		}
	}
	for _, size := range []float64{0, math.Copysign(0, -1), -1, math.Inf(1), math.Inf(-1), math.NaN()} {
		if _, err := GridBounds(GridCoord{}, size); !errors.Is(err, ErrCoordinate) {
			t.Errorf("GridBounds({}, %g) error = %v", size, err)
		}
	}
}

func TestGridBoundsDeterministicBitPatterns(t *testing.T) {
	random := rand.New(rand.NewSource(20261202))
	for i := 0; i < 160; i++ {
		// Sample across the finite exponent and mantissa ranges. Alternate ordinary
		// indices with indices close enough to the limit to expose rounding.
		exponent := uint64(random.Intn(2047))
		bits := exponent<<52 | uint64(random.Int63n(1<<52))
		size := math.Float64frombits(max(bits, 1))
		x, y := random.Int63n(100001)-50000, random.Int63n(100001)-50000
		if i%2 == 0 {
			x, y = testGridIndexLimit-random.Int63n(17), -testGridIndexLimit+random.Int63n(17)
		}
		checkGridBounds(t, GridCoord{X: x, Y: y}, size)
	}
}

func checkGridBounds(t *testing.T, cell GridCoord, size float64) {
	t.Helper()
	xMin, xMax, xOK := rationalGridAxis(cell.X, size)
	yMin, yMax, yOK := rationalGridAxis(cell.Y, size)
	got, err := GridBounds(cell, size)
	if !xOK || !yOK {
		if !errors.Is(err, ErrCoordinate) {
			t.Fatalf("GridBounds(%v, %g) = %v, %v for an empty finite cell", cell, size, got, err)
		}
		return
	}

	want := Bounds{Min: Vec2{X: xMin, Y: yMin}, Max: Vec2{X: xMax, Y: yMax}}
	if err != nil || got != want || !got.Valid() {
		t.Fatalf("GridBounds(%v, %g) = %v, %v, want %v", cell, size, got, err, want)
	}
	for _, point := range []Vec2{
		want.Min, want.Max, {X: xMin, Y: yMax}, {X: xMax, Y: yMin},
		{X: math.Nextafter(xMin, math.Inf(-1)), Y: yMin},
		{X: math.Nextafter(xMax, math.Inf(1)), Y: yMax},
		{X: xMin, Y: math.Nextafter(yMin, math.Inf(-1))},
		{X: xMax, Y: math.Nextafter(yMax, math.Inf(1))},
	} {
		// An independent quotient-and-floor oracle also classifies the
		// immediate representable neighbors of each closed endpoint.
		expected, ok := rationalLocateGrid(point, size)
		contained := ok && expected == cell
		if got.Contains(point) != contained {
			t.Fatalf("GridBounds(%v, %g).Contains(%v) disagrees with exact grid coordinate %v (valid=%t)", cell, size, point, expected, ok)
		}
		located, err := LocateGrid(point, size)
		if (ok && (err != nil || located != expected)) || (!ok && !errors.Is(err, ErrCoordinate)) {
			t.Fatalf("LocateGrid(%v, %g) = %v, %v, exact grid coordinate %v (valid=%t)", point, size, located, err, expected, ok)
		}
	}
}

// rationalGridAxis derives the exact interval by integer multiplication. The
// nearest float can land outside the half-open interval by one ULP.
func rationalGridAxis(index int64, size float64) (float64, float64, bool) {
	width := new(big.Rat).SetFloat64(size)
	lower := new(big.Rat).Mul(width, new(big.Rat).SetInt64(index))
	upper := new(big.Rat).Mul(width, new(big.Rat).SetInt64(index+1))
	maximum := new(big.Rat).SetFloat64(math.MaxFloat64)
	minimum := new(big.Rat).Neg(maximum)
	if lower.Cmp(maximum) > 0 || upper.Cmp(minimum) <= 0 {
		return 0, 0, false
	}

	first := -math.MaxFloat64
	if lower.Cmp(minimum) > 0 {
		first, _ = lower.Float64()
		if new(big.Rat).SetFloat64(first).Cmp(lower) < 0 {
			first = math.Nextafter(first, math.Inf(1))
		}
	}
	last := math.MaxFloat64
	if upper.Cmp(maximum) <= 0 {
		last, _ = upper.Float64()
		if new(big.Rat).SetFloat64(last).Cmp(upper) >= 0 {
			last = math.Nextafter(last, math.Inf(-1))
		}
	}
	return first, last, first <= last
}

func rationalLocateGrid(point Vec2, size float64) (GridCoord, bool) {
	if math.IsNaN(point.X) || math.IsInf(point.X, 0) || math.IsNaN(point.Y) || math.IsInf(point.Y, 0) {
		return GridCoord{}, false
	}
	width := new(big.Rat).SetFloat64(size)
	var axes [2]int64
	for i, value := range []float64{point.X, point.Y} {
		ratio := new(big.Rat).Quo(new(big.Rat).SetFloat64(value), width)
		floor := new(big.Int).Div(ratio.Num(), ratio.Denom())
		if !floor.IsInt64() || floor.Int64() < -testGridIndexLimit || floor.Int64() > testGridIndexLimit {
			return GridCoord{}, false
		}
		axes[i] = floor.Int64()
	}
	return GridCoord{X: axes[0], Y: axes[1]}, true
}
