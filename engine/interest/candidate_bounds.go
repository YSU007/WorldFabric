package interest

import (
	"cmp"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// Rectangles returns the union of one or more closed query rectangles.
// Its candidate boxes are deduplicated and sorted by their coordinates.
func Rectangles(bounds ...foundation.Bounds) (Region, error) {
	switch len(bounds) {
	case 0:
		return Region{}, ErrRegion
	case 1:
		return Rectangle(bounds[0])
	}
	for _, box := range bounds {
		if !box.Valid() {
			return Region{}, ErrRegion
		}
	}
	boxes := slices.Clone(bounds)
	slices.SortStableFunc(boxes, func(a, b foundation.Bounds) int {
		return cmp.Or(cmp.Compare(a.Min.X, b.Min.X), cmp.Compare(a.Min.Y, b.Min.Y),
			cmp.Compare(a.Max.X, b.Max.X), cmp.Compare(a.Max.Y, b.Max.Y))
	})
	boxes = slices.Compact(boxes)
	if len(boxes) == 1 {
		return Rectangle(boxes[0])
	}
	return Region{shape: rectangles, bounds: envelope(boxes), detail: &regionDetail{boxes: boxes}}, nil
}

// CandidateBounds returns a copy of a composite region's query boxes when
// their count is within limit. Other shapes use the single Region.Bounds.
func (r Region) CandidateBounds(limit int) []foundation.Bounds {
	if r.detail == nil || len(r.detail.boxes) > limit {
		return nil
	}
	return slices.Clone(r.detail.boxes)
}

// VisitCandidateBounds visits a composite region's boxes without copying them
// and reports whether there were any. The boxes are passed by value.
func (r Region) VisitCandidateBounds(visit func(foundation.Bounds)) bool {
	if r.detail == nil || len(r.detail.boxes) == 0 {
		return false
	}
	for _, box := range r.detail.boxes {
		visit(box)
	}
	return true
}

func envelope(boxes []foundation.Bounds) foundation.Bounds {
	bounds := boxes[0]
	for _, box := range boxes[1:] {
		bounds.Min.X = min(bounds.Min.X, box.Min.X)
		bounds.Min.Y = min(bounds.Min.Y, box.Min.Y)
		bounds.Max.X = max(bounds.Max.X, box.Max.X)
		bounds.Max.Y = max(bounds.Max.Y, box.Max.Y)
	}
	return bounds
}
