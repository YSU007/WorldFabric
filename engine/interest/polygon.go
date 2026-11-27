package interest

import (
	"math"
	"math/big"
	"slices"

	"distributed_world_engine/engine/foundation"
)

type polygonRing struct {
	vertices []foundation.Vec2
}

// Polygon copies a ring of finite points. The boundary is included and the
// interior uses the even-odd rule. The closing edge is implicit, and a repeated
// final copy of the first vertex is accepted.
func Polygon(vertices []foundation.Vec2) (Region, error) {
	if len(vertices) > 1 && vertices[len(vertices)-1] == vertices[0] {
		vertices = vertices[:len(vertices)-1]
	}
	if len(vertices) < 3 {
		return Region{}, ErrRegion
	}
	bounds := foundation.Bounds{Min: vertices[0], Max: vertices[0]}
	seen := make(map[foundation.Vec2]struct{}, len(vertices))
	var hasArea bool
	for i, p := range vertices {
		if !p.Valid() {
			return Region{}, ErrRegion
		}
		if _, exists := seen[p]; exists {
			return Region{}, ErrRegion
		}
		seen[p] = struct{}{}
		bounds.Min.X = min(bounds.Min.X, p.X)
		bounds.Min.Y = min(bounds.Min.Y, p.Y)
		bounds.Max.X = max(bounds.Max.X, p.X)
		bounds.Max.Y = max(bounds.Max.Y, p.Y)
		if i >= 2 && !hasArea {
			hasArea = orientation(vertices[0], vertices[1], p) != 0
		}
	}
	if !hasArea {
		return Region{}, ErrRegion
	}
	return Region{shape: polygon, bounds: bounds, ring: &polygonRing{vertices: slices.Clone(vertices)}}, nil
}

func (r *polygonRing) contains(p foundation.Vec2) bool {
	inside := false
	a := r.vertices[len(r.vertices)-1]
	for _, b := range r.vertices {
		if p == b {
			return true
		}
		if p.Y < min(a.Y, b.Y) || p.Y > max(a.Y, b.Y) || p.X > max(a.X, b.X) {
			a = b
			continue
		}
		if a.Y == b.Y {
			if p.X >= min(a.X, b.X) {
				return true
			}
			a = b
			continue
		}
		// Count an intersection at only the lower endpoint of an edge.
		crosses := (a.Y > p.Y) != (b.Y > p.Y)
		if p.X < min(a.X, b.X) {
			inside = inside != crosses
			a = b
			continue
		}
		side := orientation(a, b, p)
		if side == 0 {
			return true
		}
		if crosses && (side > 0) == (b.Y > a.Y) {
			inside = !inside
		}
		a = b
	}
	return inside
}

// orientation returns the sign of (b-a)×(p-a). The floating calculation is
// sufficient away from cancellation; exact rational arithmetic also handles
// finite endpoints whose differences or products over/underflow float64.
func orientation(a, b, p foundation.Vec2) int {
	left := (b.X - a.X) * (p.Y - a.Y)
	right := (b.Y - a.Y) * (p.X - a.X)
	det := left - right
	scale := math.Abs(left) + math.Abs(right)
	if scale >= 0x1p-970 && !math.IsInf(scale, 0) && math.Abs(det) > 0x1p-48*scale {
		if det > 0 {
			return 1
		}
		return -1
	}

	var ax, ay, bx, by, px, py big.Rat
	ax.SetFloat64(a.X)
	ay.SetFloat64(a.Y)
	bx.SetFloat64(b.X)
	by.SetFloat64(b.Y)
	px.SetFloat64(p.X)
	py.SetFloat64(p.Y)
	bx.Sub(&bx, &ax).Mul(&bx, py.Sub(&py, &ay))
	by.Sub(&by, &ay).Mul(&by, px.Sub(&px, &ax))
	return bx.Cmp(&by)
}
