package mesh

import "distributed_world_engine/engine/foundation"

const (
	AuthorityOffloadPath       = "/v3/authority/offload"
	RoutedAuthorityOffloadPath = "/internal/v3/authority/offload"
	AuthorityOffloadReadyPath  = "/internal/v3/authority/offload-ready"
)

type AuthorityOffloadRequest struct {
	MigrationID string              `json:"migration_id"`
	Entity      foundation.EntityID `json:"entity_id"`
	SourceEpoch foundation.Epoch    `json:"source_epoch"`
	TargetNode  foundation.NodeID   `json:"target_node"`
	TargetCell  foundation.CellID   `json:"target_cell"`
}

// AuthorityOffloadStage describes the permanent outcome of one offload.
type AuthorityOffloadStage string

const (
	OffloadCommitted AuthorityOffloadStage = "COMMITTED"
	OffloadAborted   AuthorityOffloadStage = "ABORTED"
)

// AuthorityOffloadResult reports the original outcome even if the entity
// has since transferred again. It carries no credential or entity state.
type AuthorityOffloadResult struct {
	AuthorityOffloadRequest
	Stage           AuthorityOffloadStage `json:"stage"`
	Source          Identity              `json:"source"`
	SourceCell      foundation.CellID     `json:"source_cell"`
	Target          Identity              `json:"target"`
	TargetEpoch     foundation.Epoch      `json:"target_epoch"`
	GeometryVersion uint64                `json:"geometry_version"`
	Revision        int64                 `json:"revision"`
}

type RoutedAuthorityOffloadRequest struct {
	Authority       Authority               `json:"authority"`
	Fencing         string                  `json:"fencing"`
	BalanceRevision int64                   `json:"balance_revision,omitempty"`
	Request         AuthorityOffloadRequest `json:"request"`
}
