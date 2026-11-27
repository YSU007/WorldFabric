package meshreplica

import (
	"bytes"
	"cmp"
	"errors"
	"maps"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

type replicaSet map[foundation.EntityID]ghost.Replica

var (
	errStaleReplica     = errors.New("stale replica version")
	errDivergentReplica = errors.New("conflicting views for the same replica version")
)

// advances compares two views of a single entity. A version identifies a
// specific view within an authority epoch, so conflicting retries are errors.
func advances(previous, incoming ghost.Replica) (bool, error) {
	switch {
	case incoming.Epoch < previous.Epoch:
		return false, errStaleReplica
	case incoming.Epoch > previous.Epoch:
		return true, nil
	case incoming.Owner != previous.Owner:
		return false, ghost.ErrAuthorityConflict
	case incoming.View.Version < previous.View.Version:
		return false, errStaleReplica
	case incoming.View.Version > previous.View.Version:
		return true, nil
	}
	if incoming.View.Kind != previous.View.Kind || incoming.View.Position != previous.View.Position ||
		!maps.EqualFunc(incoming.View.Components, previous.View.Components, bytes.Equal) {
		return false, errDivergentReplica
	}
	return false, nil
}

func compareChanges(a, b mesh.ReplicaChange) int { return cmp.Compare(a.ID, b.ID) }
