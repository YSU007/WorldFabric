package mesh

import (
	"strings"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

const (
	KeyedSpawnPath       = "/internal/v3/spawn"
	KeyedSpawnLookupPath = "/internal/v3/spawn/lookup"
	// KeyedSpawnScope is assigned by the Worker for the peer-only protocol.
	KeyedSpawnScope = "profile-mesh"
)

// KeyedSpawnRequest is scoped to the receiving Worker's world and space.
// Callers reuse ID and Spec until they have a known outcome.
type KeyedSpawnRequest struct {
	ID   string      `json:"id"`
	Spec entity.Spec `json:"spec"`
}

func (r KeyedSpawnRequest) Validate() error {
	if !validCreationID(r.ID) {
		return entity.ErrInvalid
	}
	return r.Spec.Validate()
}

func validCreationID(id string) bool {
	return len(id) != 0 && len(id) <= 96 && utf8.ValidString(id) && strings.TrimSpace(id) == id
}

// KeyedSpawnResult confirms the allocated ID. A lookup miss returns Entity
// zero. The result is independent of the entity's current owner or lifecycle.
type KeyedSpawnResult struct {
	Entity   foundation.EntityID `json:"entity"`
	Replayed bool                `json:"replayed"`
}
