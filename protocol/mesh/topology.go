package mesh

import (
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/partition"
)

type Topology struct {
	Version         uint64            `json:"version"`
	GeometryVersion uint64            `json:"geometry_version,omitempty"`
	Bounds          foundation.Bounds `json:"bounds"`
	Assignments     []Assignment      `json:"assignments"`
	ChangeID        string            `json:"change_id,omitempty"`
	ChangedAt       time.Time         `json:"changed_at,omitempty"`

	MotionBarriers  []foundation.Bounds `json:"motion_barriers,omitempty"`
	StickyOwnership bool                `json:"durable_sticky_ownership,omitempty"`
}

// MaxStickyAssignments bounds authority-supplier fanout for the fixed layout.
const MaxStickyAssignments = 16

// EffectiveGeometryVersion returns the generation referenced by migrations.
// Layouts saved before geometry and routing were separated use Version.
func (t Topology) EffectiveGeometryVersion() uint64 {
	if t.GeometryVersion == 0 {
		return t.Version
	}
	return t.GeometryVersion
}

type TopologyPlan struct {
	ID              string       `json:"id"`
	ExpectedVersion uint64       `json:"expected_version"`
	Assignments     []Assignment `json:"assignments"`
	Staged          bool         `json:"staged,omitempty"`
}

type Standby struct {
	Node foundation.NodeID `json:"node"`
	Cell foundation.CellID `json:"cell"`
	Zone string            `json:"zone,omitempty"`
}

func (t Topology) Layout() (*partition.Fixed, error) {
	if t.StickyOwnership && len(t.Assignments) > MaxStickyAssignments {
		return nil, fmt.Errorf("durable sticky ownership supports up to %d assignments", MaxStickyAssignments)
	}
	if len(t.MotionBarriers) != 0 {
		if _, err := movement.NewBarriers(t.Bounds, t.MotionBarriers); err != nil {
			return nil, err
		}
	}
	nodes := make(map[foundation.NodeID]struct{}, len(t.Assignments))
	cells := make([]partition.Cell, 0, len(t.Assignments))
	for _, a := range t.Assignments {
		if a.Node == "" {
			return nil, errors.New("empty mesh node ID")
		}
		if _, exists := nodes[a.Node]; exists {
			return nil, fmt.Errorf("repeated node assignment %q", a.Node)
		}
		nodes[a.Node] = struct{}{}
		cells = append(cells, partition.Cell{ID: a.Cell, Bounds: a.Bounds})
	}
	return partition.NewFixed(t.Bounds, cells)
}
