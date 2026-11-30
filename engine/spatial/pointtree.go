package spatial

import (
	"cmp"
	"container/heap"
	"math"
	"math/bits"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// Point identifies a finite position in an immutable spatial snapshot.
type Point struct {
	ID       foundation.EntityID
	Position foundation.Vec2
}

type Neighbor struct {
	Point
	Distance float64
}

type pointNode struct {
	Point
	bounds foundation.Bounds
}

// PointTree indexes a frame of point positions. The tree is immutable and
// allows concurrent queries with independent destination slices.
type PointTree struct {
	nodes []pointNode
}

func NewPointTree(points []Point) (*PointTree, error) {
	nodes := make([]pointNode, len(points))
	seen := make(map[foundation.EntityID]struct{}, len(points))
	for i, p := range points {
		if p.ID == 0 || !p.Position.Valid() {
			return nil, foundation.ErrCoordinate
		}
		if _, found := seen[p.ID]; found {
			return nil, ErrExists
		}
		seen[p.ID] = struct{}{}
		nodes[i].Point = p
	}
	if len(nodes) > 0 {
		buildPointTree(nodes, true)
	}
	return &PointTree{nodes: nodes}, nil
}

func buildPointTree(nodes []pointNode, splitX bool) foundation.Bounds {
	middle := len(nodes) / 2
	compare := comparePointY
	if splitX {
		compare = comparePointX
	}
	selectPointMedian(nodes, middle, compare)
	node := &nodes[middle]
	bounds := foundation.Bounds{Min: node.Position, Max: node.Position}
	if middle > 0 {
		bounds = unionBounds(bounds, buildPointTree(nodes[:middle], !splitX))
	}
	if middle+1 < len(nodes) {
		bounds = unionBounds(bounds, buildPointTree(nodes[middle+1:], !splitX))
	}
	node.bounds = bounds
	return bounds
}

func comparePointX(a, b pointNode) int {
	return cmp.Or(cmp.Compare(a.Position.X, b.Position.X), cmp.Compare(a.ID, b.ID))
}

func comparePointY(a, b pointNode) int {
	return cmp.Or(cmp.Compare(a.Position.Y, b.Position.Y), cmp.Compare(a.ID, b.ID))
}

// selectPointMedian partitions nodes around their middle rank. A bounded
// iteration budget keeps poor pivots from causing quadratic construction.
func selectPointMedian(nodes []pointNode, rank int, compare func(pointNode, pointNode) int) {
	budget := 2 * bits.Len(uint(len(nodes)))
	for len(nodes) > 16 && budget > 0 {
		budget--
		last := len(nodes) - 1
		pivotIndex := pointMedianOfThree(nodes, compare)
		nodes[pivotIndex], nodes[last] = nodes[last], nodes[pivotIndex]
		pivot := nodes[last]
		middle := 0
		for i := range nodes[:last] {
			if compare(nodes[i], pivot) < 0 {
				nodes[middle], nodes[i] = nodes[i], nodes[middle]
				middle++
			}
		}
		nodes[middle], nodes[last] = nodes[last], nodes[middle]
		switch {
		case rank < middle:
			nodes = nodes[:middle]
		case rank > middle:
			nodes = nodes[middle+1:]
			rank -= middle + 1
		default:
			return
		}
	}
	slices.SortFunc(nodes, compare)
}

func pointMedianOfThree(nodes []pointNode, compare func(pointNode, pointNode) int) int {
	a, b, c := 0, len(nodes)/2, len(nodes)-1
	if compare(nodes[a], nodes[b]) > 0 {
		a, b = b, a
	}
	if compare(nodes[b], nodes[c]) > 0 {
		b = c
	}
	if compare(nodes[a], nodes[b]) > 0 {
		return a
	}
	return b
}

func unionBounds(a, b foundation.Bounds) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: min(a.Min.X, b.Min.X), Y: min(a.Min.Y, b.Min.Y)},
		Max: foundation.Vec2{X: max(a.Max.X, b.Max.X), Y: max(a.Max.Y, b.Max.Y)},
	}
}

// Visit delivers points in the closed range in unspecified order. It returns
// false if the visitor stopped traversal.
func (t *PointTree) Visit(bounds foundation.Bounds, f func(Point) bool) bool {
	return !bounds.Valid() || f == nil || visitPointNodes(t.nodes, bounds, f)
}

func visitPointNodes(nodes []pointNode, bounds foundation.Bounds, f func(Point) bool) bool {
	if len(nodes) == 0 {
		return true
	}
	middle := len(nodes) / 2
	node := nodes[middle]
	if bounds.Max.X < node.bounds.Min.X || bounds.Min.X > node.bounds.Max.X ||
		bounds.Max.Y < node.bounds.Min.Y || bounds.Min.Y > node.bounds.Max.Y {
		return true
	}
	return (!bounds.Contains(node.Position) || f(node.Point)) &&
		visitPointNodes(nodes[:middle], bounds, f) && visitPointNodes(nodes[middle+1:], bounds, f)
}

// Nearest appends at most limit accepted neighbors within the closed radius,
// ordered by distance, then ID. A nil predicate accepts every candidate.
func (t *PointTree) Nearest(dst []Neighbor, center foundation.Vec2, radius float64, limit int,
	accept func(Point, float64) bool) []Neighbor {
	if !center.Valid() || !(radius >= 0) || math.IsInf(radius, 0) || limit <= 0 || len(t.nodes) == 0 {
		return dst
	}
	found := nearestPoints{center: center, radius: radius, limit: min(limit, len(t.nodes)), accept: accept,
		heap: neighborHeap(dst[len(dst):])}
	found.visit(t.nodes, boundsDistance(t.nodes[len(t.nodes)/2].bounds, center))
	slices.SortFunc(found.heap, compareNeighbor)
	return append(dst, found.heap...)
}

type nearestPoints struct {
	center foundation.Vec2
	radius float64
	limit  int
	accept func(Point, float64) bool
	heap   neighborHeap
}

func (s *nearestPoints) visit(nodes []pointNode, lower float64) {
	if lower > s.radius {
		return
	}
	middle := len(nodes) / 2
	node := nodes[middle]
	distance := math.Hypot(s.center.X-node.Position.X, s.center.Y-node.Position.Y)
	candidate := Neighbor{Point: node.Point, Distance: distance}
	if distance <= s.radius && (len(s.heap) < s.limit || compareNeighbor(candidate, s.heap[0]) < 0) &&
		(s.accept == nil || s.accept(node.Point, distance)) {
		s.keep(candidate)
	}

	left, right := nodes[:middle], nodes[middle+1:]
	if len(left) == 0 {
		if len(right) > 0 {
			s.visit(right, boundsDistance(right[len(right)/2].bounds, s.center))
		}
		return
	}
	leftDistance := boundsDistance(left[len(left)/2].bounds, s.center)
	if len(right) == 0 {
		s.visit(left, leftDistance)
		return
	}
	rightDistance := boundsDistance(right[len(right)/2].bounds, s.center)
	if rightDistance < leftDistance {
		left, right = right, left
		leftDistance, rightDistance = rightDistance, leftDistance
	}
	s.visit(left, leftDistance)
	s.visit(right, rightDistance)
}

func (s *nearestPoints) keep(candidate Neighbor) {
	if len(s.heap) < s.limit {
		s.heap = append(s.heap, candidate)
		if len(s.heap) < s.limit {
			return
		}
		heap.Init(&s.heap)
	} else {
		s.heap[0] = candidate
		heap.Fix(&s.heap, 0)
	}
	s.radius = s.heap[0].Distance
}

func boundsDistance(b foundation.Bounds, p foundation.Vec2) float64 {
	return math.Hypot(max(0, b.Min.X-p.X, p.X-b.Max.X), max(0, b.Min.Y-p.Y, p.Y-b.Max.Y))
}

func compareNeighbor(a, b Neighbor) int {
	return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.ID, b.ID))
}

type neighborHeap []Neighbor

func (h neighborHeap) Len() int           { return len(h) }
func (h neighborHeap) Less(i, j int) bool { return compareNeighbor(h[i], h[j]) > 0 }
func (h neighborHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *neighborHeap) Push(v any)        { *h = append(*h, v.(Neighbor)) }
func (h *neighborHeap) Pop() any {
	last := len(*h) - 1
	value := (*h)[last]
	*h = (*h)[:last]
	return value
}
