package interest

import (
	"math"
	"math/big"

	"distributed_world_engine/engine/foundation"
)

func slicedRegion(bounds foundation.Bounds, contains func(foundation.Vec2) bool) Region {
	return Region{shape: planarSlice, bounds: bounds, detail: &regionDetail{section: contains}}
}

func validXYPlane(z float64, world foundation.Bounds) bool {
	return !math.IsNaN(z) && !math.IsInf(z, 0) && world.Valid()
}

// exact converts a coordinate already validated as finite.
func exact(value float64) *big.Rat {
	return new(big.Rat).SetFloat64(value)
}

type exactPoint struct {
	x, y *big.Rat
}

type exactBounds struct {
	min, max exactPoint
}

func (b *exactBounds) include(p exactPoint) {
	if b.min.x == nil {
		b.min, b.max = p, p
		return
	}
	b.min = exactPoint{minRat(b.min.x, p.x), minRat(b.min.y, p.y)}
	b.max = exactPoint{maxRat(b.max.x, p.x), maxRat(b.max.y, p.y)}
}

func (b exactBounds) outward() foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: outwardFloat(b.min.x, false), Y: outwardFloat(b.min.y, false)},
		Max: foundation.Vec2{X: outwardFloat(b.max.x, true), Y: outwardFloat(b.max.y, true)},
	}
}

func minRat(a, b *big.Rat) *big.Rat {
	if a.Cmp(b) <= 0 {
		return a
	}
	return b
}

func maxRat(a, b *big.Rat) *big.Rat {
	if a.Cmp(b) >= 0 {
		return a
	}
	return b
}

// outwardFloat converts a bound already clipped to a finite float64 domain.
func outwardFloat(value *big.Rat, upper bool) float64 {
	rounded, isExact := value.Float64()
	if isExact {
		return rounded
	}
	order := exact(rounded).Cmp(value)
	if upper && order < 0 {
		return math.Nextafter(rounded, math.Inf(1))
	}
	if !upper && order > 0 {
		return math.Nextafter(rounded, math.Inf(-1))
	}
	return rounded
}
