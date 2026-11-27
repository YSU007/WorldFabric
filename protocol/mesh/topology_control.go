package mesh

import "time"

const (
	TopologyProgressPath = "/v3/topology/progress"
	TopologyCancelPath   = "/v3/topology/cancel"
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
