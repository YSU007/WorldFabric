package movement

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// MaxNavigationBarriers bounds the supplied rectangle list and the size of
// its visibility graph. Collision-only sets can use the larger MaxBarriers.
const MaxNavigationBarriers = 32

var (
	ErrNavigation = errors.New("invalid navigation configuration or endpoints")
	ErrNoRoute    = errors.New("no route found through the navigation waypoints")
)

// Navigator is an immutable visibility graph for static, closed rectangles.
// It supports concurrent route queries.
type Navigator struct {
	bounds   foundation.Bounds
	barriers *Barriers
	points   []foundation.Vec2
	edges    []float64
}

// NewNavigator makes a graph of candidate waypoints outside the obstacle
// corners. Clearance is a positive outward waypoint offset. Waypoints near
// an edge are clipped to owned coordinates and tested against the barriers.
// Each geometric edge in the graph is checked against the closed rectangles.
func NewNavigator(bounds foundation.Bounds, blockers []foundation.Bounds, clearance float64) (*Navigator, error) {
	if len(blockers) > MaxNavigationBarriers || !(clearance > 0) || math.IsInf(clearance, 0) {
		return nil, ErrNavigation
	}
	barriers, err := NewBarriers(bounds, blockers)
	if err != nil {
		return nil, errors.Join(ErrNavigation, err)
	}
	nav := &Navigator{bounds: bounds, barriers: barriers}
	ownedMax := foundation.Vec2{
		X: math.Nextafter(bounds.Max.X, bounds.Min.X),
		Y: math.Nextafter(bounds.Max.Y, bounds.Min.Y),
	}
	nav.points = make([]foundation.Vec2, 0, 4*len(barriers.blockers))
	down, up := math.Inf(-1), math.Inf(1)
	for _, box := range barriers.blockers {
		left := max(bounds.Min.X, math.Nextafter(box.Min.X-clearance, down))
		right := min(ownedMax.X, math.Nextafter(box.Max.X+clearance, up))
		bottom := max(bounds.Min.Y, math.Nextafter(box.Min.Y-clearance, down))
		top := min(ownedMax.Y, math.Nextafter(box.Max.Y+clearance, up))
		for _, p := range [...]foundation.Vec2{
			{X: left, Y: bottom}, {X: left, Y: top}, {X: right, Y: bottom}, {X: right, Y: top},
		} {
			if bounds.Owns(p) && !barriers.Blocks(p, p) {
				p.X, p.Y = canonicalZero(p.X), canonicalZero(p.Y)
				nav.points = append(nav.points, p)
			}
		}
	}
	slices.SortFunc(nav.points, func(a, b foundation.Vec2) int {
		if order := cmp.Compare(a.X, b.X); order != 0 {
			return order
		}
		return cmp.Compare(a.Y, b.Y)
	})
	nav.points = slices.Compact(nav.points)
	count := len(nav.points)
	nav.edges = make([]float64, count*count)
	for i, from := range nav.points {
		for j := i + 1; j < count; j++ {
			if to := nav.points[j]; !barriers.Blocks(from, to) {
				cost := routeDistance(from, to)
				nav.edges[i*count+j], nav.edges[j*count+i] = cost, cost
			}
		}
	}
	return nav, nil
}

type routeVertex struct {
	distance, toDestination float64
	previous                int
	settled                 bool
}

// Route returns the intermediate waypoints and destination, excluding from.
// A direct clear segment returns only to. Otherwise Route minimizes length
// over the bounded waypoint graph. Vertex selection breaks equal costs in
// canonical point order. A destination outside this graph's reach returns
// ErrNoRoute.
func (n *Navigator) Route(ctx context.Context, from, to foundation.Vec2) ([]foundation.Vec2, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == nil || n.barriers == nil || !n.bounds.Owns(from) || !n.bounds.Owns(to) || from == to {
		return nil, ErrNavigation
	}
	if !n.barriers.Blocks(from, to) {
		return []foundation.Vec2{to}, nil
	}
	if n.barriers.Blocks(to, to) {
		return nil, ErrNoRoute
	}
	count := len(n.points)
	vertices := make([]routeVertex, count)
	unreachable := math.Inf(1)
	for i, point := range n.points {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		vertex := routeVertex{distance: unreachable, toDestination: unreachable, previous: -1}
		if !n.barriers.Blocks(from, point) {
			vertex.distance = routeDistance(from, point)
		}
		if !n.barriers.Blocks(point, to) {
			vertex.toDestination = routeDistance(point, to)
		}
		vertices[i] = vertex
	}
	destination, destinationCost := -1, unreachable
	for range vertices {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		best, distance := -1, destinationCost
		for i, vertex := range vertices {
			if !vertex.settled && vertex.distance < distance {
				best, distance = i, vertex.distance
			}
		}
		if best < 0 {
			break
		}
		vertex := &vertices[best]
		vertex.settled = true
		if arrival := distance + vertex.toDestination; arrival < destinationCost {
			destination, destinationCost = best, arrival
		}
		for i, edge := range n.edges[best*count : (best+1)*count] {
			if next := &vertices[i]; !next.settled && edge > 0 && distance+edge < next.distance {
				next.distance, next.previous = distance+edge, best
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if destination < 0 {
		return nil, ErrNoRoute
	}
	path := []foundation.Vec2{to}
	for i := destination; i >= 0; i = vertices[i].previous {
		if point := n.points[i]; point != from && point != to {
			path = append(path, point)
		}
	}
	slices.Reverse(path)
	return path, nil
}

func routeDistance(from, to foundation.Vec2) float64 {
	// The graph has at most 129 legs in a simple route. Scaling by a
	// common power of two keeps distances and their sums finite even
	// when subtracting the original coordinates would overflow.
	const scale = 1.0 / 1024
	distance := math.Hypot(to.X*scale-from.X*scale, to.Y*scale-from.Y*scale)
	if distance == 0 && from != to {
		return math.SmallestNonzeroFloat64
	}
	return distance
}
