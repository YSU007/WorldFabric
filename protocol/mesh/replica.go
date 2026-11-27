package mesh

import (
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
)

type ReplicaRequest struct {
	Bounds          foundation.Bounds       `json:"bounds"`
	Regions         []foundation.Bounds     `json:"regions,omitempty"`
	ChunkCoverage   *interest.ChunkCoverage `json:"chunk_coverage,omitempty"`
	GlobalKind      string                  `json:"global_kind,omitempty"`
	Generation      string                  `json:"generation"`
	After           uint64                  `json:"after"`
	TopologyVersion uint64                  `json:"topology_version,omitempty"`
}

// Matches selects public state at the stored position or of the global kind.
func (r ReplicaRequest) Matches(position foundation.Vec2, kind string) bool {
	if r.GlobalKind != "" && kind == r.GlobalKind {
		return true
	}
	if !r.Bounds.Contains(position) {
		return false
	}
	if r.ChunkCoverage != nil {
		return r.ChunkCoverage.Contains(position)
	}
	if len(r.Regions) == 0 {
		return true
	}
	for _, region := range r.Regions {
		if region.Contains(position) {
			return true
		}
	}
	return false
}

func (r ReplicaRequest) ValidSelection() bool {
	if !r.Bounds.Valid() || len(r.GlobalKind) > 128 || len(r.Regions) > profile.MaxCandidateRegions {
		return false
	}
	if r.ChunkCoverage != nil {
		return len(r.Regions) == 0 && r.ChunkCoverage.Valid()
	}
	for _, region := range r.Regions {
		if !region.Valid() || !r.Bounds.Contains(region.Min) || !r.Bounds.Contains(region.Max) {
			return false
		}
	}
	return true
}

func (r ReplicaRequest) Empty() bool {
	return r.Bounds == (foundation.Bounds{}) && len(r.Regions) == 0 && r.ChunkCoverage == nil && r.GlobalKind == "" &&
		r.Generation == "" && r.After == 0 && r.TopologyVersion == 0
}

type ReplicaFrame struct {
	Generation string          `json:"generation"`
	Base       uint64          `json:"base"`
	Sequence   uint64          `json:"sequence"`
	Reset      bool            `json:"reset"`
	Changes    []ReplicaChange `json:"changes"`
}

type ReplicaChange struct {
	ID      foundation.EntityID `json:"id"`
	Replica *ghost.Replica      `json:"replica,omitempty"`
}

type RoutedCommand struct {
	Authority Authority      `json:"authority"`
	Command   entity.Command `json:"command"`
}

type Empty struct{}
