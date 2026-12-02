// Package interest defines local interest regions and observer replication.
package interest

import (
	"cmp"
	"errors"
	"math"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

var ErrRegion = errors.New("invalid interest region")

type shape uint8

const (
	rectangle shape = iota + 1
	circle
	polygon
	planarSlice
	cellSet
	chunkSet
	rectangles
	chunkMask
)

type Region struct {
	shape  shape
	bounds foundation.Bounds
	center foundation.Vec2
	radius float64
	detail *regionDetail
}

// Composite shapes share this optional storage. Rectangles and circles have
// no detail, and the Region value carries a single pointer.
type regionDetail struct {
	vertices []foundation.Vec2
	section  func(foundation.Vec2) bool
	boxes    []foundation.Bounds
	chunks   *chunkSelection
	coverage *ChunkCoverage
}

func Rectangle(bounds foundation.Bounds) (Region, error) {
	if !bounds.Valid() {
		return Region{}, ErrRegion
	}
	return Region{shape: rectangle, bounds: bounds}, nil
}

func Circle(center foundation.Vec2, radius float64) (Region, error) {
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: center.X - radius, Y: center.Y - radius},
		Max: foundation.Vec2{X: center.X + radius, Y: center.Y + radius},
	}
	if radius < 0 || !bounds.Valid() {
		return Region{}, ErrRegion
	}
	return Region{shape: circle, bounds: bounds, center: center, radius: radius}, nil
}

func (r Region) Valid() bool               { return r.shape != 0 }
func (r Region) Bounds() foundation.Bounds { return r.bounds }

func (r Region) Contains(p foundation.Vec2) bool {
	if !r.Valid() || !r.bounds.Contains(p) {
		return false
	}
	switch r.shape {
	case circle:
		return math.Hypot(p.X-r.center.X, p.Y-r.center.Y) <= r.radius
	case polygon:
		return r.detail.containsPolygon(p)
	case planarSlice:
		return r.detail.section(p)
	case cellSet, rectangles:
		for _, box := range r.detail.boxes {
			if box.Contains(p) {
				return true
			}
		}
		return false
	case chunkSet:
		coord, err := foundation.LocateGrid(p, r.detail.chunks.size)
		_, selected := r.detail.chunks.coords[coord]
		return err == nil && selected
	case chunkMask:
		return r.detail.coverage.Contains(p)
	default:
		return true
	}
}

// Visibility is a trusted, read-only authorization predicate. Nil denies all.
type Visibility func(entity.View) bool

type ChangeKind string

const (
	Enter  ChangeKind = "enter"
	Update ChangeKind = "update"
	Leave  ChangeKind = "leave"
)

type Change struct {
	Kind    ChangeKind          `json:"kind"`
	ID      foundation.EntityID `json:"id"`
	Version foundation.Version  `json:"version"`
	View    *entity.View        `json:"view,omitempty"`
}

// Frame updates a single local observer cursor. Reset replaces the entire
// client baseline. Apply frames in the order they were produced.
type Frame struct {
	Reset   bool     `json:"reset"`
	Changes []Change `json:"changes,omitempty"`
}

// Tracker is scoped to one observer and space and requires serialized calls.
type Tracker struct {
	previous map[foundation.EntityID]foundation.Version
	scratch  map[foundation.EntityID]foundation.Version
}

// Diff accepts at most one authorized view per entity from a consistent read.
func (t *Tracker) Diff(views []entity.View, reset bool) Frame {
	if t.scratch == nil {
		t.scratch = make(map[foundation.EntityID]foundation.Version, len(views))
	}
	clear(t.scratch)
	frame := Frame{Reset: reset}
	for _, view := range views {
		old, seen := t.previous[view.ID]
		t.scratch[view.ID] = view.Version
		if !reset && seen && old == view.Version {
			continue
		}
		kind := Update
		if reset || !seen {
			kind = Enter
		}
		changed := view
		frame.Changes = append(frame.Changes, Change{Kind: kind, ID: view.ID, Version: view.Version, View: &changed})
	}
	if !reset {
		for id, version := range t.previous {
			if _, visible := t.scratch[id]; !visible {
				frame.Changes = append(frame.Changes, Change{Kind: Leave, ID: id, Version: version})
			}
		}
	}
	t.previous, t.scratch = t.scratch, t.previous
	slices.SortFunc(frame.Changes, func(a, b Change) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return frame
}
