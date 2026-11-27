package mesh

import (
	"encoding/hex"

	"distributed_world_engine/engine/foundation"
)

const (
	ObservedQueryPath   = "/internal/v4/observation"
	ReleaseObserverPath = "/internal/v4/observation/release"
	ObserverStaleCode   = "observer_stale"
	ObserverLimitCode   = "observer_limit"
)

// ObserverOperation identifies one trusted Gateway request. ValidUntilUnixMS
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
