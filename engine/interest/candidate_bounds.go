package interest

import (
	"slices"

	"distributed_world_engine/engine/foundation"
)

// CandidateBounds returns a copy of a disjoint region's query boxes when
// their count is within limit. Other shapes use the single Region.Bounds.
func (r Region) CandidateBounds(limit int) []foundation.Bounds {
	if r.detail == nil || len(r.detail.boxes) > limit {
		return nil
	}
	return slices.Clone(r.detail.boxes)
}

// VisitCandidateBounds visits a disjoint region's boxes without copying them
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
