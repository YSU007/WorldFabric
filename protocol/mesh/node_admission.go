package mesh

import "distributed_world_engine/engine/foundation"

const (
	NodeAddPath    = "/v3/nodes/add"
	NodeRetirePath = "/v3/nodes/retire"
)

type NodeAddRequest struct {
	Node foundation.NodeID `json:"node"`
	Cell foundation.CellID `json:"cell"`
	Zone string            `json:"zone,omitempty"`
}

type NodeRetireRequest struct {
	Node foundation.NodeID `json:"node"`
}

// NodeAdmission binds a durable NodeID to one Cell and optional failure domain.
type NodeAdmission struct {
	NodeAddRequest
	Retired bool `json:"retired,omitempty"`
}
