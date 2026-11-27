package mesh

import (
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	TopologyProgressPath = "/v3/topology/progress"
	TopologyCancelPath   = "/v3/topology/cancel"
	TopologyRetargetPath = "/v3/topology/retarget"
)

// TopologyProgress describes the active durable topology change.
type TopologyProgress struct {
	ID              string    `json:"id"`
	ExpectedVersion uint64    `json:"expected_version"`
	Phase           string    `json:"phase"`
	Processed       uint64    `json:"processed"`
	StartedAt       time.Time `json:"started_at"`
}

type TopologyCancelRequest struct {
	ID string `json:"id"`
}

// TopologyRetargetRequest preserves the in-flight change's geometry and
// replaces one missing destination with another configured Node in that Cell.
type TopologyRetargetRequest struct {
	ID              string            `json:"id"`
	FailedNode      foundation.NodeID `json:"failed_node"`
	ReplacementNode foundation.NodeID `json:"replacement_node"`
}
