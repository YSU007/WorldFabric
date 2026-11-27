package mesh

import (
	"encoding/hex"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

const (
	ObservedQueryPath          = "/internal/v4/observation"
	ObservedCandidateQueryPath = "/internal/v4/observation/candidates"
	ReleaseObserverPath        = "/internal/v4/observation/release"
	ObserverStaleCode          = "observer_stale"
	ObserverLimitCode          = "observer_limit"
)

// ObserverOperation identifies one trusted observation request. ValidUntilUnixMS
// bounds how long an already-issued request can be replayed after a release.
type ObserverOperation struct {
	World            foundation.WorldID `json:"world"`
	Space            foundation.SpaceID `json:"space"`
	ID               string             `json:"observer_id"`
	Serial           uint64             `json:"serial"`
	ValidUntilUnixMS int64              `json:"valid_until_unix_ms"`
}

func (o ObserverOperation) ValidIdentity() bool {
	if len(o.ID) != 32 || o.Serial == 0 {
		return false
	}
	_, err := hex.DecodeString(o.ID)
	return err == nil
}

type ObservedQuery struct {
	ObserverOperation
	Bounds foundation.Bounds `json:"bounds"`
}

// ObservedCandidateQuery retains the same conservative selection as the
// stateless candidate query. It never carries a caller-supplied replica cursor.
type ObservedCandidateQuery struct {
	ObserverOperation
	Bounds        foundation.Bounds       `json:"bounds"`
	Regions       []foundation.Bounds     `json:"regions,omitempty"`
	ChunkCoverage *interest.ChunkCoverage `json:"chunk_coverage,omitempty"`
	GlobalKind    string                  `json:"global_kind,omitempty"`
}

func (r ObservedCandidateQuery) Selection() ReplicaRequest {
	return ReplicaRequest{Bounds: r.Bounds, Regions: r.Regions, ChunkCoverage: r.ChunkCoverage, GlobalKind: r.GlobalKind}
}
