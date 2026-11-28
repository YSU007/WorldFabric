package interest

import (
	"math"
	"math/big"

	"distributed_world_engine/engine/foundation"
)

// Sphere is an immutable, closed three-dimensional ball. Construct it with
// NewSphere. A zero-value Sphere has no valid geometry.
type Sphere struct {
	volume *sphereVolume
}

type sphereVolume struct {
	center   foundation.Vec3
	x, y, z  *big.Rat
	radiusSq *big.Rat
}

func NewSphere(center foundation.Vec3, radius float64) (Sphere, error) {
	if !center.Valid() || radius < 0 || math.IsNaN(radius) || math.IsInf(radius, 0) {
		return Sphere{}, ErrRegion
	}
	r := exact(radius)
	return Sphere{volume: &sphereVolume{
		center: center, x: exact(center.X), y: exact(center.Y), z: exact(center.Z),
		radiusSq: new(big.Rat).Mul(r, r),
	}}, nil
}

func (s Sphere) Contains(point foundation.Vec3) bool {
	if s.volume == nil || !point.Valid() {
		return false
	}
	distanceSq := s.volume.xyDistanceSq(foundation.Vec2{X: point.X, Y: point.Y})
	distanceSq.Add(distanceSq, squaredOffset(point.Z, s.volume.z))
	return distanceSq.Cmp(s.volume.radiusSq) <= 0
}

// SliceXY intersects the sphere with the plane at z and clips it to world.
// It returns (Region{}, false, nil) for an empty intersection.
func (s Sphere) SliceXY(z float64, world foundation.Bounds) (Region, bool, error) {
	v := s.volume
	if v == nil || !validXYPlane(z, world) {
		return Region{}, false, ErrRegion
	}
	radiusSq := new(big.Rat).Sub(v.radiusSq, squaredOffset(z, v.z))
	if radiusSq.Sign() < 0 {
		return Region{}, false, nil
	}
	closest := foundation.Vec2{
		X: min(max(v.center.X, world.Min.X), world.Max.X),
		Y: min(max(v.center.Y, world.Min.Y), world.Max.Y),
	}
	if v.xyDistanceSq(closest).Cmp(radiusSq) > 0 {
		return Region{}, false, nil
	}

	// The candidate rectangle uses an upper radius estimate. The exact
	// squared radius handles the boundary and all final membership tests.
	upper := new(big.Float).SetPrec(128).SetMode(big.ToPositiveInf)
	upper.SetRat(radiusSq)
	upper.Sqrt(upper)
	radius, _ := upper.Rat(nil)
	x0, x1 := clipDiskAxis(v.x, radius, world.Min.X, world.Max.X)
	y0, y1 := clipDiskAxis(v.y, radius, world.Min.Y, world.Max.Y)
	extents := exactBounds{min: exactPoint{x0, y0}, max: exactPoint{x1, y1}}
	region := slicedRegion(extents.outward(), func(p foundation.Vec2) bool {
		return v.xyDistanceSq(p).Cmp(radiusSq) <= 0
	})
	return region, true, nil
}

func (v *sphereVolume) xyDistanceSq(point foundation.Vec2) *big.Rat {
	xSq := squaredOffset(point.X, v.x)
	return xSq.Add(xSq, squaredOffset(point.Y, v.y))
}

func squaredOffset(value float64, center *big.Rat) *big.Rat {
	delta := exact(value)
	delta.Sub(delta, center)
	return delta.Mul(delta, delta)
}

func clipDiskAxis(center, radius *big.Rat, lo, hi float64) (*big.Rat, *big.Rat) {
	lower := new(big.Rat).Sub(center, radius)
	upper := new(big.Rat).Add(center, radius)
	return maxRat(exact(lo), lower), minRat(exact(hi), upper)
}
