package v1

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
)

const BoundaryGhostQuery = "entity-boundary-ghosts"

type BoundaryGhost struct {
	Ghost
	ReplicaWorker  foundation.NodeID `json:"replicaWorker"`
	SupplierWorker foundation.NodeID `json:"supplierWorker"`
}

type BoundaryGhostSource struct {
	WorkerID   foundation.NodeID `json:"workerId"`
	InstanceID string            `json:"instanceId"`
	CellID     foundation.CellID `json:"cellId,omitempty"`
	SampledAt  *time.Time        `json:"sampledAt,omitempty"`
	Status     string            `json:"status"`
}

type BoundaryGhosts struct {
	InstanceID string                `json:"instanceId"`
	WorldID    foundation.WorldID    `json:"worldId"`
	SpaceID    foundation.SpaceID    `json:"spaceId"`
	EntityID   foundation.EntityID   `json:"entityId,string"`
	Sources    []BoundaryGhostSource `json:"sources"`
	Replicas   []BoundaryGhost       `json:"replicas"`
}

type BoundaryGhostInspector interface {
	BoundaryGhosts(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID) (BoundaryGhosts, error)
}

func BoundaryGhostHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		world, space, err := ParseScope(r.URL.Query())
		id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil || parseErr != nil || id == 0 {
			WriteError(w, ErrBadQuery)
			return
		}
		source, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := source.(BoundaryGhostInspector)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.BoundaryGhosts(r.Context(), world, space, foundation.EntityID(id))
		reply(w, result, err)
	}
}

func (c *Client) BoundaryGhosts(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID,
) (BoundaryGhosts, error) {
	var out BoundaryGhosts
	path := "/entity/" + strconv.FormatUint(uint64(id), 10) + "/ghosts"
	if err := c.get(ctx, path, scope(world, space), &out); err != nil {
		return BoundaryGhosts{}, err
	}
	if out.InstanceID == "" || (c.instance != "" && c.instance != out.InstanceID) ||
		out.WorldID != world || out.SpaceID != space || out.EntityID != id || len(out.Sources) != 1 || len(out.Replicas) > 8 {
		return BoundaryGhosts{}, ErrUnavailable
	}
	source := out.Sources[0]
	if source.WorkerID == "" || source.InstanceID != out.InstanceID || source.CellID == "" ||
		source.SampledAt == nil || source.SampledAt.IsZero() || (source.Status != "complete" && source.Status != "partial") {
		return BoundaryGhosts{}, ErrUnavailable
	}
	for _, replica := range out.Replicas {
		if replica.ReplicaWorker != source.WorkerID || replica.ReplicaCell != source.CellID || replica.SourceCell == "" ||
			replica.SupplierWorker == "" || replica.Epoch == 0 || replica.ViewVersion == 0 {
			return BoundaryGhosts{}, ErrUnavailable
		}
	}
	return out, nil
}
