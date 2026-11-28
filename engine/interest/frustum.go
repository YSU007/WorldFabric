package interest

import (
	"math"
	"math/big"

	"distributed_world_engine/engine/foundation"
)

// Plane describes a closed inward half-space. A point p is inside when
// Normal·p + Offset >= 0. Normals may use any finite, nonzero scale.
type Plane struct {
	Normal foundation.Vec3
	Offset float64
}

// Frustum is an immutable intersection of six inward planes and an explicit
// finite clipping box. Construct it with NewFrustum.
type Frustum struct {
	volume *frustumVolume
}

type frustumVolume struct {
	bounds foundation.Bounds3
	planes [6]exactPlane
}

type exactPlane struct {
	x, y, z, offset *big.Rat
}

// NewFrustum validates the planes and clipping box. Their closed intersection
// may be empty. Planes can be provided in any order.
func NewFrustum(bounds foundation.Bounds3, planes [6]Plane) (Frustum, error) {
	if !bounds.Valid() {
		return Frustum{}, ErrRegion
	}
	volume := &frustumVolume{bounds: bounds}
	for i, plane := range planes {
		n := plane.Normal
		if !n.Valid() || n == (foundation.Vec3{}) || math.IsNaN(plane.Offset) || math.IsInf(plane.Offset, 0) {
			return Frustum{}, ErrRegion
		}
		volume.planes[i] = exactPlane{exact(n.X), exact(n.Y), exact(n.Z), exact(plane.Offset)}
	}
	return Frustum{volume: volume}, nil
}

func (f Frustum) Contains(point foundation.Vec3) bool {
	if f.volume == nil || !f.volume.bounds.Contains(point) {
		return false
	}
	p := exactPoint{exact(point.X), exact(point.Y)}
	z := exact(point.Z)
	for _, plane := range f.volume.planes {
		if !plane.slice(z).contains(p) {
			return false
		}
	}
	return true
}

// SliceXY intersects the frustum with the plane at z and clips it to world.
// It returns (Region{}, false, nil) for an empty intersection.
func (f Frustum) SliceXY(z float64, world foundation.Bounds) (Region, bool, error) {
	v := f.volume
	if v == nil || !validXYPlane(z, world) {
		return Region{}, false, ErrRegion
	}
	box := v.bounds
	if z < box.Min.Z || z > box.Max.Z {
		return Region{}, false, nil
	}
	domain := foundation.Bounds{
		Min: foundation.Vec2{X: max(box.Min.X, world.Min.X), Y: max(box.Min.Y, world.Min.Y)},
		Max: foundation.Vec2{X: min(box.Max.X, world.Max.X), Y: min(box.Max.Y, world.Max.Y)},
	}
	if !domain.Valid() {
		return Region{}, false, nil
	}
	height := exact(z)
	var planes [6]halfplane
	n := 0
	for _, plane := range v.planes {
		slice := plane.slice(height)
		if slice.a.Sign() == 0 && slice.b.Sign() == 0 {
			if slice.c.Sign() < 0 {
				return Region{}, false, nil
			}
			continue
		}
		planes[n] = slice
		n++
	}
	section := planes[:n]
	bounds, ok := halfplaneBounds(section, domain)
	if !ok {
		return Region{}, false, nil
	}
	return slicedRegion(bounds, func(p foundation.Vec2) bool {
		return insidePlanes(section, exactPoint{exact(p.X), exact(p.Y)})
	}), true, nil
}

type halfplane struct {
	a, b, c *big.Rat
}

func (p exactPlane) slice(z *big.Rat) halfplane {
	c := new(big.Rat).Mul(p.z, z)
	return halfplane{p.x, p.y, c.Add(c, p.offset)}
}

func (h halfplane) contains(p exactPoint) bool {
	var ax, by big.Rat
	ax.Mul(h.a, p.x)
	by.Mul(h.b, p.y)
	return ax.Add(&ax, &by).Add(&ax, h.c).Sign() >= 0
}

func insidePlanes(planes []halfplane, p exactPoint) bool {
	for _, plane := range planes {
		if !plane.contains(p) {
			return false
		}
	}
	return true
}

// With the rectangle constraints the section is compact. Each axis extreme
// occurs at an intersection of two nonparallel boundaries, including when
// the section degenerates to a segment or a point.
func halfplaneBounds(planes []halfplane, domain foundation.Bounds) (foundation.Bounds, bool) {
	zero, one, minusOne := exact(0), exact(1), exact(-1)
	var constraints [10]halfplane
	n := copy(constraints[:], planes)
	all := append(constraints[:n],
		halfplane{one, zero, exact(-domain.Min.X)},
		halfplane{minusOne, zero, exact(domain.Max.X)},
		halfplane{zero, one, exact(-domain.Min.Y)},
		halfplane{zero, minusOne, exact(domain.Max.Y)},
	)
	var extents exactBounds
	for i, first := range all {
		for _, second := range all[i+1:] {
			point, ok := intersectPlanes(first, second)
			if ok && insidePlanes(all, point) {
				extents.include(point)
			}
		}
	}
	if extents.min.x == nil {
		return foundation.Bounds{}, false
	}
	return extents.outward(), true
}

func intersectPlanes(first, second halfplane) (exactPoint, bool) {
	det := productDifference(first.a, second.b, second.a, first.b)
	if det.Sign() == 0 {
		return exactPoint{}, false
	}
	x := productDifference(first.b, second.c, second.b, first.c)
	y := productDifference(second.a, first.c, first.a, second.c)
	return exactPoint{x.Quo(x, det), y.Quo(y, det)}, true
}

func productDifference(a, b, c, d *big.Rat) *big.Rat {
	left := new(big.Rat).Mul(a, b)
	var right big.Rat
	right.Mul(c, d)
	return left.Sub(left, &right)
}
