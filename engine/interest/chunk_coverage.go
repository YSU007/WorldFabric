package interest

import "distributed_world_engine/engine/foundation"

// MaxCoverageChunks bounds the wire mask and the work needed to build it.
const MaxCoverageChunks = 1 << 18

// ChunkCoverage is a row-major bitset of stable GridCoords. A selected chunk
// is a coarse candidate. Callers still test exact observation geometry.
type ChunkCoverage struct {
	Origin foundation.GridCoord `json:"origin"`
	Size   float64              `json:"chunk_size"`
	Width  uint32               `json:"width"`
	Height uint32               `json:"height"`
	Bits   []byte               `json:"bits"`
}

// NewChunkCoverage allocates the inclusive span if it fits the coverage budget.
func NewChunkCoverage(lo, hi foundation.GridCoord, size float64) (*ChunkCoverage, error) {
	if !lo.Valid() || !hi.Valid() || !foundation.ValidGridSize(size) {
		return nil, ErrRegion
	}
	width, height := hi.X-lo.X+1, hi.Y-lo.Y+1
	if width <= 0 || height <= 0 || width > MaxCoverageChunks || height > MaxCoverageChunks/width {
		return nil, ErrRegion
	}
	return &ChunkCoverage{
		Origin: lo, Size: size, Width: uint32(width), Height: uint32(height),
		Bits: make([]byte, (width*height+7)/8),
	}, nil
}

// Valid checks decoded dimensions and all arithmetic before the mask is used.
func (c *ChunkCoverage) Valid() bool {
	if c == nil || !c.Origin.Valid() || !foundation.ValidGridSize(c.Size) ||
		c.Width == 0 || c.Height == 0 || c.Width > MaxCoverageChunks || c.Height > MaxCoverageChunks/c.Width {
		return false
	}
	// Adding a bounded dimension to a valid origin fits int64. The resulting
	// coordinate must also remain within LocateGrid's range.
	hi := foundation.GridCoord{X: c.Origin.X + int64(c.Width) - 1, Y: c.Origin.Y + int64(c.Height) - 1}
	cells := c.Width * c.Height
	if !hi.Valid() || len(c.Bits) != int((cells+7)/8) {
		return false
	}
	return cells%8 == 0 || c.Bits[len(c.Bits)-1]>>(cells%8) == 0
}

// Set marks an inclusive rectangular span in a coverage built by
// NewChunkCoverage. A span outside the original allocation is invalid.
func (c *ChunkCoverage) Set(lo, hi foundation.GridCoord) error {
	if !c.Valid() || !lo.Valid() || !hi.Valid() || lo.X > hi.X || lo.Y > hi.Y ||
		lo.X < c.Origin.X || lo.Y < c.Origin.Y ||
		hi.X >= c.Origin.X+int64(c.Width) || hi.Y >= c.Origin.Y+int64(c.Height) {
		return ErrRegion
	}
	width := int64(c.Width)
	startX, endX := lo.X-c.Origin.X, hi.X-c.Origin.X
	for y := lo.Y - c.Origin.Y; y <= hi.Y-c.Origin.Y; y++ {
		start, end := y*width+startX, y*width+endX
		first, last := start/8, end/8
		leading, trailing := byte(0xff<<(start%8)), byte(0xff>>(7-end%8))
		if first == last {
			c.Bits[first] |= leading & trailing
			continue
		}
		c.Bits[first] |= leading
		for i := first + 1; i < last; i++ {
			c.Bits[i] = 0xff
		}
		c.Bits[last] |= trailing
	}
	return nil
}

// Contains reports membership at the same half-open chunk boundaries as
// LocateGrid. The caller must first validate a mask received from the wire.
func (c *ChunkCoverage) Contains(position foundation.Vec2) bool {
	coord, err := foundation.LocateGrid(position, c.Size)
	if err != nil {
		return false
	}
	x, y := coord.X-c.Origin.X, coord.Y-c.Origin.Y
	if x < 0 || y < 0 || x >= int64(c.Width) || y >= int64(c.Height) {
		return false
	}
	index := y*int64(c.Width) + x
	return c.Bits[index/8]&(1<<(index%8)) != 0
}

// Intersects reports whether a closed box may contain a position in a
// selected chunk. The caller must first validate a mask received on the wire.
// When a bound cannot be mapped to a supported coordinate, keep the candidate.
func (c *ChunkCoverage) Intersects(bounds foundation.Bounds) bool {
	if !bounds.Valid() {
		return false
	}
	lo, loErr := foundation.LocateGrid(bounds.Min, c.Size)
	hi, hiErr := foundation.LocateGrid(bounds.Max, c.Size)
	if loErr != nil || hiErr != nil {
		return true
	}
	width := int64(c.Width)
	x0, x1 := max(0, lo.X-c.Origin.X), min(width-1, hi.X-c.Origin.X)
	y0, y1 := max(0, lo.Y-c.Origin.Y), min(int64(c.Height)-1, hi.Y-c.Origin.Y)
	if x0 > x1 || y0 > y1 {
		return false
	}
	if x0 == 0 && x1 == width-1 {
		return c.anySet(y0*width, (y1+1)*width-1)
	}
	for y := y0; y <= y1; y++ {
		if c.anySet(y*width+x0, y*width+x1) {
			return true
		}
	}
	return false
}

func (c *ChunkCoverage) anySet(start, end int64) bool {
	first, last := start/8, end/8
	leading, trailing := byte(0xff<<(start%8)), byte(0xff>>(7-end%8))
	if first == last {
		return c.Bits[first]&leading&trailing != 0
	}
	if c.Bits[first]&leading != 0 || c.Bits[last]&trailing != 0 {
		return true
	}
	for _, b := range c.Bits[first+1 : last] {
		if b != 0 {
			return true
		}
	}
	return false
}
