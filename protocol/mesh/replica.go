package mesh

import (
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
)

type ReplicaRequest struct {
	Bounds          foundation.Bounds `json:"bounds"`
	Generation      string            `json:"generation"`
	After           uint64            `json:"after"`
	TopologyVersion uint64            `json:"topology_version,omitempty"`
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
