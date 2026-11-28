// Package spatial provides point indexes for bounded world simulations.
package spatial

import (
	"errors"

	"distributed_world_engine/engine/foundation"
)

var (
	ErrExists  = errors.New("point already indexed")
	ErrMissing = errors.New("point is missing from index")
)

// Index stores the positions of point entities. Mutations leave the index
// unchanged on error. Query appends each ID within the closed bounds once, in
// unspecified order, and ignores invalid bounds. Callers exclude mutations
// from other operations. Concurrent queries are allowed.
type Index interface {
	Insert(foundation.EntityID, foundation.Vec2) error
	Move(foundation.EntityID, foundation.Vec2) error
	Remove(foundation.EntityID) error
	Query(dst []foundation.EntityID, bounds foundation.Bounds) []foundation.EntityID
}

type Grid struct {
	size    float64
	points  map[foundation.EntityID]entry
	buckets map[foundation.GridCoord]map[foundation.EntityID]struct{}
}

type entry struct {
	position foundation.Vec2
	bucket   foundation.GridCoord
}

func NewGrid(size float64) (*Grid, error) {
	if !foundation.ValidGridSize(size) {
		return nil, foundation.ErrCoordinate
	}
	return &Grid{
		size: size, points: make(map[foundation.EntityID]entry),
		buckets: make(map[foundation.GridCoord]map[foundation.EntityID]struct{}),
	}, nil
}

func (g *Grid) Insert(id foundation.EntityID, pos foundation.Vec2) error {
	if _, exists := g.points[id]; exists {
		return ErrExists
	}
	bucket, err := foundation.LocateGrid(pos, g.size)
	if err != nil {
		return err
	}
	g.points[id] = entry{position: pos, bucket: bucket}
	g.add(id, bucket)
	return nil
}

func (g *Grid) Move(id foundation.EntityID, pos foundation.Vec2) error {
	before, exists := g.points[id]
	if !exists {
		return ErrMissing
	}
	bucket, err := foundation.LocateGrid(pos, g.size)
	if err != nil {
		return err
	}
	if bucket != before.bucket {
		g.remove(id, before.bucket)
		g.add(id, bucket)
	}
	g.points[id] = entry{position: pos, bucket: bucket}
	return nil
}

func (g *Grid) Remove(id foundation.EntityID) error {
	before, exists := g.points[id]
	if !exists {
		return ErrMissing
	}
	g.remove(id, before.bucket)
	delete(g.points, id)
	return nil
}

func (g *Grid) Query(dst []foundation.EntityID, bounds foundation.Bounds) []foundation.EntityID {
	if !bounds.Valid() || len(g.points) == 0 {
		return dst
	}
	lo, loErr := foundation.LocateGrid(bounds.Min, g.size)
	hi, hiErr := foundation.LocateGrid(bounds.Max, g.size)
	width, height := hi.X-lo.X+1, hi.Y-lo.Y+1
	// Iterate populated entries for very large or sparse queries.
	if loErr != nil || hiErr != nil || width > int64(len(g.points))/height {
		for id, point := range g.points {
			if bounds.Contains(point.position) {
				dst = append(dst, id)
			}
		}
		return dst
	}
	for x := lo.X; x <= hi.X; x++ {
		for y := lo.Y; y <= hi.Y; y++ {
			for id := range g.buckets[foundation.GridCoord{X: x, Y: y}] {
				if bounds.Contains(g.points[id].position) {
					dst = append(dst, id)
				}
			}
		}
	}
	return dst
}

func (g *Grid) add(id foundation.EntityID, bucket foundation.GridCoord) {
	if g.buckets[bucket] == nil {
		g.buckets[bucket] = make(map[foundation.EntityID]struct{})
	}
	g.buckets[bucket][id] = struct{}{}
}

func (g *Grid) remove(id foundation.EntityID, bucket foundation.GridCoord) {
	delete(g.buckets[bucket], id)
	if len(g.buckets[bucket]) == 0 {
		delete(g.buckets, bucket)
	}
}
