package spatial

import (
	"math"

	"distributed_world_engine/engine/foundation"
)

// HexGrid indexes points in pointy-top hexagonal buckets. Queries still use
// closed Cartesian rectangles and test the original coordinates for matches.
type HexGrid struct {
	size    float64
	points  map[foundation.EntityID]hexEntry
	buckets map[axialCoord]map[foundation.EntityID]struct{}
}

type axialCoord struct{ q, r int64 }

type hexEntry struct {
	position foundation.Vec2
	bucket   axialCoord
	bucketed bool
}

// NewHexGrid uses a center-to-vertex radius in world units. Every finite point
// is supported. Points outside the reliable axial range use the point scan.
func NewHexGrid(size float64) (*HexGrid, error) {
	if !foundation.ValidGridSize(size) {
		return nil, foundation.ErrCoordinate
	}
	return &HexGrid{
		size: size, points: make(map[foundation.EntityID]hexEntry),
		buckets: make(map[axialCoord]map[foundation.EntityID]struct{}),
	}, nil
}

func (g *HexGrid) Insert(id foundation.EntityID, pos foundation.Vec2) error {
	if _, exists := g.points[id]; exists {
		return ErrExists
	}
	if !pos.Valid() {
		return foundation.ErrCoordinate
	}
	next := g.locate(pos)
	g.points[id] = next
	g.add(id, next)
	return nil
}

func (g *HexGrid) Move(id foundation.EntityID, pos foundation.Vec2) error {
	before, exists := g.points[id]
	if !exists {
		return ErrMissing
	}
	if !pos.Valid() {
		return foundation.ErrCoordinate
	}
	next := g.locate(pos)
	if before.bucketed != next.bucketed || before.bucket != next.bucket {
		g.remove(id, before)
		g.add(id, next)
	}
	g.points[id] = next
	return nil
}

func (g *HexGrid) Remove(id foundation.EntityID) error {
	before, exists := g.points[id]
	if !exists {
		return ErrMissing
	}
	g.remove(id, before)
	delete(g.points, id)
	return nil
}

func (g *HexGrid) Query(dst []foundation.EntityID, bounds foundation.Bounds) []foundation.EntityID {
	if !bounds.Valid() || len(g.points) == 0 {
		return dst
	}
	loQ, hiR, lowOK := g.axial(foundation.Vec2{X: bounds.Min.X, Y: bounds.Max.Y})
	hiQ, loR, highOK := g.axial(foundation.Vec2{X: bounds.Max.X, Y: bounds.Min.Y})
	if lowOK && highOK {
		// q increases with X and decreases with Y. r increases with Y.
		// The corrected axis is the negation of the two rounded axes,
		// each at most half a unit away. The computed cube sum is below
		// 2^49 in magnitude, so forming s adds at most 1/32 of a unit.
		lo := axialCoord{q: minHexBucket(loQ), r: minHexBucket(loR)}
		hi := axialCoord{q: maxHexBucket(hiQ), r: maxHexBucket(hiR)}
		width, height := hi.q-lo.q+1, hi.r-lo.r+1
		// Use division so a huge Cartesian rectangle cannot overflow a
		// probe count. Its normalized corners also exclude all outliers.
		if width <= int64(len(g.points))/height {
			for q := lo.q; q <= hi.q; q++ {
				for r := lo.r; r <= hi.r; r++ {
					for id := range g.buckets[axialCoord{q: q, r: r}] {
						if bounds.Contains(g.points[id].position) {
							dst = append(dst, id)
						}
					}
				}
			}
			return dst
		}
	}
	for id, point := range g.points {
		if bounds.Contains(point.position) {
			dst = append(dst, id)
		}
	}
	return dst
}

const hexAdjustment = 1 + 1.0/32

func minHexBucket(axis float64) int64 {
	return int64(math.Ceil(math.Nextafter(axis-hexAdjustment, math.Inf(-1))))
}

func maxHexBucket(axis float64) int64 {
	return int64(math.Floor(math.Nextafter(axis+hexAdjustment, math.Inf(1))))
}

func (g *HexGrid) locate(pos foundation.Vec2) hexEntry {
	q, r, ok := g.axial(pos)
	if !ok {
		return hexEntry{position: pos}
	}
	return hexEntry{position: pos, bucket: roundAxial(q, r), bucketed: true}
}

// Keep enough precision for the cube-coordinate correction. Larger inputs
// may even overflow during division. They remain in the backing point map.
const maxHexScaledCoordinate = 1 << 48

func (g *HexGrid) axial(pos foundation.Vec2) (q, r float64, ok bool) {
	x, y := pos.X/g.size, pos.Y/g.size
	if math.Abs(x) > maxHexScaledCoordinate || math.Abs(y) > maxHexScaledCoordinate {
		return 0, 0, false
	}
	const sqrt3Over3 = 0.57735026918962576451
	return math.FMA(sqrt3Over3, x, -y/3), (2.0 / 3) * y, true
}

func roundAxial(q, r float64) axialCoord {
	s := -q - r
	rq, rr, rs := math.Round(q), math.Round(r), math.Round(s)
	qError, rError, sError := math.Abs(rq-q), math.Abs(rr-r), math.Abs(rs-s)
	// Restore the cube invariant. On equal errors prefer q, then r, then s.
	switch {
	case qError >= rError && qError >= sError:
		rq = -rr - rs
	case rError >= sError:
		rr = -rq - rs
	}
	return axialCoord{q: int64(rq), r: int64(rr)}
}

func (g *HexGrid) add(id foundation.EntityID, point hexEntry) {
	if !point.bucketed {
		return
	}
	if g.buckets[point.bucket] == nil {
		g.buckets[point.bucket] = make(map[foundation.EntityID]struct{})
	}
	g.buckets[point.bucket][id] = struct{}{}
}

func (g *HexGrid) remove(id foundation.EntityID, point hexEntry) {
	if !point.bucketed {
		return
	}
	delete(g.buckets[point.bucket], id)
	if len(g.buckets[point.bucket]) == 0 {
		delete(g.buckets, point.bucket)
	}
}
