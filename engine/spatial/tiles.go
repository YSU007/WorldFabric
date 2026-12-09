package spatial

import (
	"errors"
	"math"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
)

const (
	MaxTileDepth = 10
	MaxTilePage  = 256
	MaxTileKinds = 16
)

var (
	ErrTilesDisabled = errors.New("spatial tile aggregation is disabled")
	ErrTileRange     = errors.New("invalid spatial tile range")
	ErrTileBudget    = errors.New("spatial tile range exceeds the page budget")
	ErrTileKind      = errors.New("unsupported spatial tile entity kind")
)

// TileRange selects complete tiles in a Space-relative grid, with the
// entire Space at level zero. A page never has to visit entities or empty grid cells
// outside this range.
type TileRange struct {
	Level         uint8
	X, Y          uint16
	Width, Height uint16
}

type Tile struct {
	X, Y     uint16
	Bounds   foundation.Bounds
	Entities uint64
}

type TilePage struct {
	Bounds      foundation.Bounds
	Revision    uint64
	EntityCount uint64
	Tiles       []Tile
}

type TileAddress struct {
	x, y  uint16
	level uint8
}

func (c TileAddress) key() uint32 {
	return uint32(c.level)<<(2*MaxTileDepth) | uint32(c.y)<<MaxTileDepth | uint32(c.x)
}

func (c TileAddress) parent() TileAddress {
	return TileAddress{x: c.x >> 1, y: c.y >> 1, level: c.level - 1}
}

// TileIndex keeps sparse counts for one fixed set of bounds. Callers serialize
// updates with publication and use the same lock to capture an observation page.
type TileIndex struct {
	bounds   foundation.Bounds
	depth    uint8
	x, y     tileAxis
	revision uint64
	entities uint64
	counts   map[uint32]uint64
}

func NewTileIndex(bounds foundation.Bounds, depth uint8) (*TileIndex, error) {
	if depth == 0 {
		return nil, nil
	}
	if !ValidTileGrid(bounds, depth) {
		return nil, ErrTileRange
	}
	return &TileIndex{
		bounds: bounds, depth: depth, revision: 1, counts: make(map[uint32]uint64),
		x: newTileAxis(bounds.Min.X, bounds.Max.X, depth),
		y: newTileAxis(bounds.Min.Y, bounds.Max.Y, depth),
	}, nil
}

// EmptyCounter starts independent counts on the same immutable tile grid.
func (a *TileIndex) EmptyCounter() *TileIndex {
	return &TileIndex{bounds: a.bounds, depth: a.depth, x: a.x, y: a.y, revision: 1, counts: make(map[uint32]uint64)}
}

// ValidTileKind accepts configured kind identifiers and bounds their wire size.
func ValidTileKind(kind string) bool {
	return kind != "" && len(kind) <= 64 && utf8.ValidString(kind) && strings.TrimSpace(kind) == kind &&
		!strings.ContainsFunc(kind, unicode.IsControl)
}

// ValidTileGrid reports whether the tiles have representable boundaries.
func ValidTileGrid(bounds foundation.Bounds, depth uint8) bool {
	return depth <= MaxTileDepth && bounds.Valid() &&
		tileAxisSupported(bounds.Min.X, bounds.Max.X, depth) && tileAxisSupported(bounds.Min.Y, bounds.Max.Y, depth)
}

func (a *TileIndex) Contains(position foundation.Vec2) bool { return a.bounds.Contains(position) }

func tileAxisSupported(lo, hi float64, depth uint8) bool {
	span := hi - lo
	largest := max(math.Abs(lo), math.Abs(hi))
	ulp := math.Nextafter(largest, math.Inf(1)) - largest
	return span > 0 && !math.IsInf(span, 0) && math.Ldexp(span, -int(depth)) >= 2*ulp
}

// Each axis stores only its split coordinates. Tile counters remain sparse.
type tileAxis struct {
	splits []float64
	scale  float64
}

func newTileAxis(lo, hi float64, depth uint8) tileAxis {
	n := 1 << depth
	axis := tileAxis{splits: make([]float64, n+1), scale: float64(n) / (hi - lo)}
	axis.splits[0], axis.splits[n] = lo, hi
	for stride := n; stride > 1; stride /= 2 {
		for i := 0; i < n; i += stride {
			left, right := axis.splits[i], axis.splits[i+stride]
			axis.splits[i+stride/2] = left + (right-left)*0.5
		}
	}
	return axis
}

func (a tileAxis) locate(point float64) uint16 {
	last := len(a.splits) - 1
	index := (point - a.splits[0]) * a.scale
	if index >= 0 && index <= float64(last) {
		guess := min(int(index), last-1)
		if point >= a.splits[guess] && point < a.splits[guess+1] {
			return uint16(guess)
		}
	}
	// An estimated coordinate can straddle an exact split after rounding.
	i, found := slices.BinarySearch(a.splits, point)
	if !found {
		i--
	}
	return uint16(max(0, min(i, last-1)))
}

func (a *TileIndex) Leaf(p foundation.Vec2) TileAddress {
	return TileAddress{x: a.x.locate(p.X), y: a.y.locate(p.Y), level: a.depth}
}

func (a *TileIndex) tileBounds(c TileAddress) foundation.Bounds {
	shift := a.depth - c.level
	return foundation.Bounds{
		Min: foundation.Vec2{X: a.x.splits[c.x<<shift], Y: a.y.splits[c.y<<shift]},
		Max: foundation.Vec2{X: a.x.splits[(c.x+1)<<shift], Y: a.y.splits[(c.y+1)<<shift]},
	}
}

func (a *TileIndex) Add(c TileAddress) {
	a.entities++
	for c.level > 0 {
		a.counts[c.key()]++
		c = c.parent()
	}
	a.revision++
}

// AddCount adds weighted observations on the same sparse tile hierarchy.
func (a *TileIndex) AddCount(c TileAddress, count uint64) {
	if count == 0 {
		return
	}
	a.entities += count
	for c.level > 0 {
		a.counts[c.key()] += count
		c = c.parent()
	}
	a.revision++
}

// RemoveCount removes previously added observations at their original leaf.
func (a *TileIndex) RemoveCount(c TileAddress, count uint64) {
	if count == 0 {
		return
	}
	a.entities -= count
	for c.level > 0 {
		key := c.key()
		if a.counts[key] == count {
			delete(a.counts, key)
		} else {
			a.counts[key] -= count
		}
		c = c.parent()
	}
	a.revision++
}

func (a *TileIndex) decrement(c TileAddress) {
	key := c.key()
	if a.counts[key] == 1 {
		delete(a.counts, key)
	} else {
		a.counts[key]--
	}
}

func (a *TileIndex) Remove(c TileAddress) {
	a.entities--
	for c.level > 0 {
		a.decrement(c)
		c = c.parent()
	}
	a.revision++
}

func (a *TileIndex) Move(from, to TileAddress) {
	if from == to {
		return
	}
	for from != to {
		a.decrement(from)
		a.counts[to.key()]++
		from, to = from.parent(), to.parent()
	}
	a.revision++
}

// Validate checks a complete row-major page against a configured index depth.
func (q TileRange) Validate(depth uint8) error {
	if q.Level > depth || q.Width == 0 || q.Height == 0 ||
		uint32(q.X)+uint32(q.Width) > 1<<q.Level || uint32(q.Y)+uint32(q.Height) > 1<<q.Level {
		return ErrTileRange
	}
	if int(q.Width)*int(q.Height) > MaxTilePage {
		return ErrTileBudget
	}
	return nil
}

// Count returns the total represented by the current index.
func (a *TileIndex) Count() uint64 { return a.entities }

// ActiveTiles counts populated coordinates across all configured levels.
func (a *TileIndex) ActiveTiles() int {
	if a.entities == 0 {
		return 0
	}
	return len(a.counts) + 1 // The root count is stored separately.
}

func (a *TileIndex) tileCount(address TileAddress) uint64 {
	if address.level == 0 {
		return a.entities
	}
	return a.counts[address.key()]
}

// CountRange sums complete tiles in a validated window without allocating a
// tile page or visiting individual entities.
func (a *TileIndex) CountRange(q TileRange) uint64 {
	var total uint64
	for y := q.Y; y < q.Y+q.Height; y++ {
		for x := q.X; x < q.X+q.Width; x++ {
			total += a.tileCount(TileAddress{x: x, y: y, level: q.Level})
		}
	}
	return total
}

// Observe reads one validated page. Work is bounded by the tile window.
func (a *TileIndex) Observe(q TileRange) TilePage {
	out := TilePage{Bounds: a.bounds, Revision: a.revision, EntityCount: a.entities, Tiles: make([]Tile, 0, int(q.Width)*int(q.Height))}
	for y := q.Y; y < q.Y+q.Height; y++ {
		for x := q.X; x < q.X+q.Width; x++ {
			address := TileAddress{x: x, y: y, level: q.Level}
			out.Tiles = append(out.Tiles, Tile{X: x, Y: y, Bounds: a.tileBounds(address), Entities: a.tileCount(address)})
		}
	}
	return out
}

// CoverTileRange finds all complete tiles intersecting the requested inclusive
// bounds. A split coordinate belongs to the upper tile, as with the index.
func CoverTileRange(world, region foundation.Bounds, level uint8) (TileRange, error) {
	if !ValidTileGrid(world, level) || !region.Valid() || !world.Contains(region.Min) || !world.Contains(region.Max) ||
		region.Min.X >= region.Max.X || region.Min.Y >= region.Max.Y {
		return TileRange{}, ErrTileRange
	}
	x0, x1 := tileAtLevel(world.Min.X, world.Max.X, region.Min.X, level), tileAtLevel(world.Min.X, world.Max.X, region.Max.X, level)
	y0, y1 := tileAtLevel(world.Min.Y, world.Max.Y, region.Min.Y, level), tileAtLevel(world.Min.Y, world.Max.Y, region.Max.Y, level)
	return TileRange{Level: level, X: x0, Y: y0, Width: x1 - x0 + 1, Height: y1 - y0 + 1}, nil
}

func tileAtLevel(lo, hi, coordinate float64, level uint8) uint16 {
	var index uint16
	for range level {
		index <<= 1
		mid := lo + (hi-lo)*0.5
		if coordinate < mid {
			hi = mid
		} else {
			lo = mid
			index++
		}
	}
	return index
}
