package spatial

import (
	"slices"

	"distributed_world_engine/engine/foundation"
)

// QueryBuckets appends each ID in the union of buckets intersecting boxes.
// Points in a matching bucket can lie outside the boxes. It reports false and
// leaves dst unchanged when the sum of bucket probes and candidate points
// would exceed the index population, or a box cannot be mapped to the grid.
func (g *Grid) QueryBuckets(dst []foundation.EntityID, boxes ...foundation.Bounds) ([]foundation.EntityID, bool) {
	type span struct{ min, max foundation.GridCoord }
	var single [1]span
	spans := single[:0]
	budget := int64(len(g.points))
	for _, box := range boxes {
		if !box.Valid() {
			return dst, false
		}
		lo, loErr := foundation.LocateGrid(box.Min, g.size)
		hi, hiErr := foundation.LocateGrid(box.Max, g.size)
		width, height := hi.X-lo.X+1, hi.Y-lo.Y+1
		if loErr != nil || hiErr != nil || width > budget/height {
			return dst, false
		}
		budget -= width * height
		spans = append(spans, span{min: lo, max: hi})
	}
	var seen map[foundation.GridCoord]struct{}
	if len(spans) > 1 {
		seen = make(map[foundation.GridCoord]struct{})
	}
	var small [16]map[foundation.EntityID]struct{}
	buckets := small[:0]
	count := 0
	for _, span := range spans {
		for x := span.min.X; x <= span.max.X; x++ {
			for y := span.min.Y; y <= span.max.Y; y++ {
				coord := foundation.GridCoord{X: x, Y: y}
				bucket := g.buckets[coord]
				if len(bucket) == 0 {
					continue
				}
				if seen != nil {
					if _, duplicate := seen[coord]; duplicate {
						continue
					}
					seen[coord] = struct{}{}
				}
				if int64(len(bucket)) > budget {
					return dst, false
				}
				budget -= int64(len(bucket))
				count += len(bucket)
				buckets = append(buckets, bucket)
			}
		}
	}
	dst = slices.Grow(dst, count)
	for _, bucket := range buckets {
		for id := range bucket {
			dst = append(dst, id)
		}
	}
	return dst, true
}

// QueryBucket appends the points in one grid coordinate in unspecified order.
func (g *Grid) QueryBucket(dst []foundation.EntityID, coord foundation.GridCoord) []foundation.EntityID {
	for id := range g.buckets[coord] {
		dst = append(dst, id)
	}
	return dst
}
