// Package foundation defines identities, logical time, and spatial geometry.
package foundation

import (
	"errors"
	"math"
	"time"
)

type WorldID string
type SpaceID string
type CellID string
type NodeID string
type EntityID uint64
type Version uint64
type Epoch uint64
type TickID uint64
type SimTime time.Duration

type Vec2 struct {
	X, Y float64
}

func (v Vec2) Valid() bool {
	return finite(v.X) && finite(v.Y)
}

// Bounds is a closed two-dimensional query rectangle. Equal endpoints are valid.
type Bounds struct {
	Min, Max Vec2
}

func (b Bounds) Valid() bool {
	return b.Min.Valid() && b.Max.Valid() && b.Min.X <= b.Max.X && b.Min.Y <= b.Max.Y
}

func (b Bounds) Contains(p Vec2) bool {
	return p.X >= b.Min.X && p.X <= b.Max.X && p.Y >= b.Min.Y && p.Y <= b.Max.Y
}

// Owns uses half-open bounds, so a point on an internal boundary has one owner.
func (b Bounds) Owns(p Vec2) bool {
	return p.X >= b.Min.X && p.X < b.Max.X && p.Y >= b.Min.Y && p.Y < b.Max.Y
}

var ErrCoordinate = errors.New("coordinate outside supported grid range")

type GridCoord struct {
	X, Y int64
}

const gridCoordLimit = 1 << 52

// Valid reports whether the coordinate fits LocateGrid's supported range.
func (c GridCoord) Valid() bool {
	return c.X >= -gridCoordLimit && c.X <= gridCoordLimit && c.Y >= -gridCoordLimit && c.Y <= gridCoordLimit
}

func ValidGridSize(size float64) bool { return finite(size) && size > 0 }

// LocateGrid resolves a point to a half-open grid bucket. Indices must fit in the
// exactly representable integer range used for boundary correction.
func LocateGrid(p Vec2, size float64) (GridCoord, error) {
	if !p.Valid() || !ValidGridSize(size) {
		return GridCoord{}, ErrCoordinate
	}
	x, okX := gridAxis(p.X, size)
	y, okY := gridAxis(p.Y, size)
	if !okX || !okY {
		return GridCoord{}, ErrCoordinate
	}
	return GridCoord{X: x, Y: y}, nil
}

func gridAxis(value, size float64) (int64, bool) {
	index := math.Floor(value / size)
	if index < -gridCoordLimit || index > gridCoordLimit+1 {
		return 0, false
	}
	// Division can round a coordinate immediately below a boundary up to it.
	if math.FMA(-index, size, value) < 0 {
		index--
	}
	return int64(index), index >= -gridCoordLimit && index <= gridCoordLimit
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
