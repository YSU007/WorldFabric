package mesh

import (
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

type Topology struct {
	Version     uint64            `json:"version"`
	Bounds      foundation.Bounds `json:"bounds"`
	Assignments []Assignment      `json:"assignments"`
	ChangeID    string            `json:"change_id,omitempty"`
	ChangedAt   time.Time         `json:"changed_at,omitempty"`
}

type TopologyPlan struct {
	ID              string       `json:"id"`
	ExpectedVersion uint64       `json:"expected_version"`
	Assignments     []Assignment `json:"assignments"`
}

type Standby struct {
	Node foundation.NodeID `json:"node"`
	Cell foundation.CellID `json:"cell"`
	Zone string            `json:"zone,omitempty"`
}

func (t Topology) Layout() (*partition.Fixed, error) {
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
