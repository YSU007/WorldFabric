package balance

import (
	"math"
	"sort"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

type cut struct {
	axis          partition.Axis
	at            float64
	upperFraction float64
}

func (p Policy) planSplit(layout *partition.Fixed, cells []partition.Cell, loads map[foundation.CellID]measured,
	targets []SplitTarget, now time.Time, measuredSplit bool,
) PlacementPlan {
	var best PlacementPlan
	for _, cell := range cells {
		source, ok := loads[cell.ID]
		if !ok || source.pressure < p.High || !p.cool(source.LastChanged, now) {
			continue
		}
		first, second := partition.AxisX, partition.AxisY
		if cell.Bounds.Max.X-cell.Bounds.Min.X < cell.Bounds.Max.Y-cell.Bounds.Min.Y {
			first, second = second, first
		}
		cuts := p.cuts(cell.Bounds, source.Histogram, first, measuredSplit)
		cuts = append(cuts, p.cuts(cell.Bounds, source.Histogram, second, measuredSplit)...)
		for _, target := range targets {
			if _, occupied := layout.BoundsOf(target.Cell); occupied || !p.cool(target.LastChanged, now) {
				continue
			}
			penalty := p.transferCost(source, target.Zone)
			for _, candidate := range cuts {
				moved := candidate.upperFraction
				gain := source.pressure * min(moved, 1-moved)
				score := gain - moved*penalty
				if finitePositive(score) && score >= p.Hysteresis && score > best.Score {
					best = PlacementPlan{
						Plan:   Plan{Kind: Split, Cell: cell.ID, Other: target.Cell, Axis: candidate.axis, At: candidate.at, Score: score},
						Target: target,
					}
				}
			}
		}
	}
	return best
}

func (p Policy) cuts(bounds foundation.Bounds, histogram []Sample, axis partition.Axis, measuredSplit bool) []cut {
	low, high, side := bounds.Min.X, bounds.Max.X, bounds.Max.Y-bounds.Min.Y
	if axis == partition.AxisY {
		low, high, side = bounds.Min.Y, bounds.Max.Y, bounds.Max.X-bounds.Min.X
	}
	if side < p.MinSize || (high-low)/2 < p.MinSize {
		return nil
	}
	first := max(low+p.MinSize, math.Nextafter(low, high))
	last := min(high-p.MinSize, math.Nextafter(high, low))
	if first > last {
		return nil
	}

	samples := orderSamples(histogram, axis)
	if measuredSplit && len(samples) == 0 {
		return nil
	}
	prefix := make([]float64, len(samples)+1)
	positions := make([]float64, 0, len(samples)+3)
	positions = append(positions, midpoint(low, high), first, last)
	for i, sample := range samples {
		prefix[i+1] = prefix[i] + sample.cost
		if i > 0 && samples[i-1].at < sample.at {
			// The cut must place an equal-coordinate bin on the upper side.
			positions = append(positions, max(midpoint(samples[i-1].at, sample.at), math.Nextafter(samples[i-1].at, sample.at)))
		}
	}
	var output []cut
	seen := make(map[float64]struct{}, len(positions))
	for _, at := range positions {
		at = max(first, min(last, at))
		if p.ChunkSize != 0 {
			clip := bounds
			if axis == partition.AxisX {
				clip.Min.X, clip.Max.X = math.Nextafter(first, low), math.Nextafter(last, high)
			} else {
				clip.Min.Y, clip.Max.Y = math.Nextafter(first, low), math.Nextafter(last, high)
			}
			aligned, err := partition.ChunkAlignedCut(clip, axis, at, p.ChunkSize)
			if err != nil {
				continue
			}
			at = aligned
		}
		if _, duplicate := seen[at]; duplicate || !(low < at && at < high) ||
			at-low < p.MinSize || high-at < p.MinSize {
			continue
		}
		seen[at] = struct{}{}
		var moved float64
		if len(samples) == 0 {
			// Without spatial measurements, approximate a uniform load.
			width := high - low
			if math.IsInf(width, 1) {
				moved = (high/2 - at/2) / (high/2 - low/2)
			} else {
				moved = (high - at) / width
			}
		} else {
			firstUpper := sort.Search(len(samples), func(i int) bool { return samples[i].at >= at })
			total := prefix[len(samples)]
			moved = (total - prefix[firstUpper]) / total
		}
		output = append(output, cut{axis: axis, at: at, upperFraction: moved})
	}
	return output
}

func midpoint(a, b float64) float64 {
	return a/2 + b/2
}
