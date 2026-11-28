package authority

import (
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestValidateStickyResizeShape(t *testing.T) {
	west := resizeShapeAssignment("west", "west-node", "one", 0, 0, 4, 8)
	middle := resizeShapeAssignment("middle", "mid-node", "one", 4, 0, 8, 8)
	east := resizeShapeAssignment("east", "east-node", "two", 8, 0, 12, 8)
	base := []mesh.Assignment{west, middle, east}

	westShort := west
	westShort.Bounds.Max.X = 2
	added := resizeShapeAssignment("added", "added-node", "three", 2, 0, 4, 8)
	split := []mesh.Assignment{east, middle, added, westShort}
	north := west
	north.Bounds.Min.Y = 5
	south := resizeShapeAssignment("south", "south-node", "one", 0, 0, 4, 5)
	horizontal := []mesh.Assignment{south, north, east, middle}

	midWide, eastShort := middle, east
	midWide.Bounds.Max.X = 9
	eastShort.Bounds.Min.X = 9
	boundary := []mesh.Assignment{eastShort, midWide, west}

	substitute := middle
	substitute.Cell, substitute.Node = "replacement", "replacement-node"
	substitute.Bounds.Max.X = 9
	owner := west
	owner.Node = "other-node"
	zone := east
	zone.Zone = "other-zone"
	twoExtra := []mesh.Assignment{
		resizeShapeAssignment("added-low", "low-node", "one", 0, 0, 1, 8),
		resizeShapeAssignment("added-high", "high-node", "two", 1, 0, 2, 8),
		resizeShapeAssignment("west", "west-node", "one", 2, 0, 4, 8),
		middle, east,
	}

	tests := []struct {
		name              string
		current, proposed []mesh.Assignment
		added, removed    foundation.CellID
		conflict          bool
	}{
		{name: "reordered boundary edit", current: base, proposed: boundary},
		{name: "vertical split", current: base, proposed: split, added: added.Cell},
		{name: "vertical merge", current: split, proposed: base, removed: added.Cell},
		{name: "horizontal split with upper survivor", current: base, proposed: horizontal, added: south.Cell},
		{name: "horizontal merge with upper survivor", current: horizontal, proposed: base, removed: south.Cell},
		{name: "reordered no-op", current: base, proposed: []mesh.Assignment{east, west, middle}, conflict: true},
		{name: "Cell substitution plus boundary edit", current: base,
			proposed: []mesh.Assignment{west, substitute, eastShort}, conflict: true},
		{name: "owner change", current: base, proposed: []mesh.Assignment{owner, midWide, eastShort}, conflict: true},
		{name: "zone change", current: base, proposed: []mesh.Assignment{westShort, added, middle, zone}, conflict: true},
		{name: "split and unrelated edit", current: base,
			proposed: []mesh.Assignment{westShort, added, midWide, eastShort}, conflict: true},
		{name: "merge and unrelated edit", current: split, proposed: boundary, conflict: true},
		{name: "two additions", current: base, proposed: twoExtra, conflict: true},
		{name: "two removals", current: twoExtra, proposed: base, conflict: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			current := resizeShapeTopology(t, slices.Clone(tc.current))
			proposed := resizeShapeTopology(t, slices.Clone(tc.proposed))
			added, removed, err := validateStickyResizeShape(current, proposed)
			if tc.conflict {
				if !errors.Is(err, ErrConflict) || added != nil || removed != nil {
					t.Fatalf("invalid resize returned added=%+v removed=%+v err=%v", added, removed, err)
				}
				return
			}
			if err != nil || added != resizeShapeAssignmentPointer(proposed.Assignments, tc.added) ||
				removed != resizeShapeAssignmentPointer(current.Assignments, tc.removed) {
				t.Fatalf("resize returned added=%+v removed=%+v err=%v", added, removed, err)
			}
			if !slices.Equal(current.Assignments, tc.current) || !slices.Equal(proposed.Assignments, tc.proposed) {
				t.Fatal("resize validation changed an input layout")
			}
		})
	}
}

func TestStickyRectangularUnion(t *testing.T) {
	whole := resizeShapeBounds(0, 0, 8, 8)
	a := resizeShapeBounds(0, 0, 4, 8)
	tests := []struct {
		name string
		b    foundation.Bounds
	}{
		{name: "overlap", b: resizeShapeBounds(3, 0, 8, 8)},
		{name: "gap", b: resizeShapeBounds(5, 0, 8, 8)},
		{name: "corner contact", b: resizeShapeBounds(4, 8, 8, 10)},
		{name: "partial edge", b: resizeShapeBounds(4, 2, 8, 8)},
		{name: "too short", b: resizeShapeBounds(4, 0, 7, 8)},
		{name: "too wide", b: resizeShapeBounds(4, 0, 9, 8)},
		{name: "degenerate", b: resizeShapeBounds(4, 0, 4, 8)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if stickyRectangularUnion(whole, a, tc.b) || stickyRectangularUnion(whole, tc.b, a) {
				t.Fatal("accepted an inexact rectangular union")
			}
		})
	}

	extreme := resizeShapeBounds(-math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64, math.MaxFloat64)
	low, high := extreme, extreme
	low.Max.X, high.Min.X = 0, 0
	if !stickyRectangularUnion(extreme, high, low) {
		t.Fatal("finite edges should remain exact when the total width overflows")
	}
}

func resizeShapeAssignment(cell foundation.CellID, node foundation.NodeID, zone string, x1, y1, x2, y2 float64) mesh.Assignment {
	return mesh.Assignment{Cell: cell, Node: node, Zone: zone, Bounds: resizeShapeBounds(x1, y1, x2, y2)}
}

func resizeShapeBounds(x1, y1, x2, y2 float64) foundation.Bounds {
	return foundation.Bounds{Min: foundation.Vec2{X: x1, Y: y1}, Max: foundation.Vec2{X: x2, Y: y2}}
}

func resizeShapeTopology(t *testing.T, assignments []mesh.Assignment) mesh.Topology {
	t.Helper()
	topology := mesh.Topology{Bounds: resizeShapeBounds(0, 0, 12, 8), Assignments: assignments, StickyOwnership: true}
	if _, err := topology.Layout(); err != nil {
		t.Fatalf("invalid topology fixture: %v", err)
	}
	return topology
}

func resizeShapeAssignmentPointer(assignments []mesh.Assignment, id foundation.CellID) *mesh.Assignment {
	for i := range assignments {
		if assignments[i].Cell == id {
			return &assignments[i]
		}
	}
	return nil
}
