package movement

import (
	"cmp"
	"errors"
	"math"
	"math/big"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// MaxBarriers bounds the static barrier list before deduplication.
const MaxBarriers = 256

var ErrBarriers = errors.New("invalid movement barriers")

// Barriers is an immutable set of closed rectangles. A segment can touch a
// barrier at its starting point and immediately leave, but any later contact
// blocks the segment. Barriers can be queried concurrently.
type Barriers struct {
	blockers []foundation.Bounds
}

// NewBarriers makes a canonical copy of positive finite rectangles contained
// in bounds. Equal rectangles count as one barrier.
func NewBarriers(bounds foundation.Bounds, blockers []foundation.Bounds) (*Barriers, error) {
	if !positiveBounds(bounds) || len(blockers) > MaxBarriers {
		return nil, ErrBarriers
	}
	canonical := make([]foundation.Bounds, 0, len(blockers))
	for _, box := range blockers {
		if !positiveBounds(box) || !bounds.Contains(box.Min) || !bounds.Contains(box.Max) {
			return nil, ErrBarriers
		}
		box.Min.X, box.Min.Y = canonicalZero(box.Min.X), canonicalZero(box.Min.Y)
		box.Max.X, box.Max.Y = canonicalZero(box.Max.X), canonicalZero(box.Max.Y)
		canonical = append(canonical, box)
	}
	slices.SortFunc(canonical, compareBoxes)
	return &Barriers{blockers: slices.Compact(canonical)}, nil
}

func positiveBounds(b foundation.Bounds) bool {
	return b.Valid() && b.Min.X < b.Max.X && b.Min.Y < b.Max.Y
}

func canonicalZero(coordinate float64) float64 {
	if coordinate == 0 {
		return 0
	}
	return coordinate
}

func compareBoxes(a, b foundation.Bounds) int {
	if order := cmp.Compare(a.Min.X, b.Min.X); order != 0 {
		return order
	}
	if order := cmp.Compare(a.Min.Y, b.Min.Y); order != 0 {
		return order
	}
	if order := cmp.Compare(a.Max.X, b.Max.X); order != 0 {
		return order
	}
	return cmp.Compare(a.Max.Y, b.Max.Y)
}

// Bounds returns a copy sorted by Min.X, Min.Y, Max.X and Max.Y.
func (b *Barriers) Bounds() []foundation.Bounds {
	if b == nil {
		return nil
	}
	return slices.Clone(b.blockers)
}

// Blocks reports whether the segment has contact after its start. Invalid
// coordinates are treated as blocked when the set contains barriers.
func (b *Barriers) Blocks(from, to foundation.Vec2) bool {
	if b == nil || len(b.blockers) == 0 {
		return false
	}
	if !from.Valid() || !to.Valid() {
		return true
	}
	right := max(from.X, to.X)
	for _, box := range b.blockers {
		if box.Min.X > right {
			break
		}
		x, ok := clipAxis(from.X, to.X, box.Min.X, box.Max.X)
		if !ok {
			continue
		}
		y, ok := clipAxis(from.Y, to.Y, box.Min.Y, box.Max.Y)
		if ok && entersBeforeExit(x.entry, y.exit) && entersBeforeExit(y.entry, x.exit) {
			return true
		}
	}
	return false
}

// A missing entry is t=0, and a missing exit is t=1. For an edge inside
// the segment, start < edge <= end after normalizing the direction.
type axisSpan struct {
	entry, exit edgeTime
}

type edgeTime struct {
	start, edge, end float64
}

func clipAxis(start, end, low, high float64) (axisSpan, bool) {
	if start == end {
		return axisSpan{}, low <= start && start <= high
	}
	if start > end {
		start, end, low, high = -start, -end, -high, -low
	}
	// A start on the trailing edge exits at t=0 and has no later contact.
	if end < low || start >= high {
		return axisSpan{}, false
	}
	var span axisSpan
	if start < low {
		span.entry = edgeTime{start: start, edge: low, end: end}
	}
	if end > high {
		span.exit = edgeTime{start: start, edge: high, end: end}
	}
	return span, true
}

func entersBeforeExit(entry, exit edgeTime) bool {
	if entry.start == entry.end || exit.start == exit.end {
		return true
	}
	entryLow, entryHigh := entry.enclose()
	exitLow, exitHigh := exit.enclose()
	if entryHigh <= exitLow {
		return true
	}
	if entryLow > exitHigh {
		return false
	}
	// The crossing times are too close for rounded arithmetic, or a
	// subtraction overflowed. Compare the exact binary64 coordinate ratios.
	var exactEntry, exactExit big.Rat
	entry.exact(&exactEntry)
	exit.exact(&exactExit)
	return exactEntry.Cmp(&exactExit) <= 0
}

func (t edgeTime) enclose() (float64, float64) {
	numerator := t.edge - t.start
	denominator := t.end - t.start
	if math.IsInf(denominator, 1) {
		return 0, 1
	}
	down, up := math.Inf(-1), math.Inf(1)
	denominatorLow := math.Nextafter(denominator, down)
	if denominatorLow <= 0 {
		return 0, 1
	}
	low := math.Nextafter(math.Nextafter(numerator, down)/math.Nextafter(denominator, up), down)
	high := math.Nextafter(math.Nextafter(numerator, up)/denominatorLow, up)
	return max(0, low), min(1, high)
}

func (t edgeTime) exact(value *big.Rat) {
	var start, denominator big.Rat
	start.SetFloat64(t.start)
	denominator.SetFloat64(t.end)
	denominator.Sub(&denominator, &start)
	value.SetFloat64(t.edge)
	value.Sub(value, &start)
	value.Quo(value, &denominator)
}
