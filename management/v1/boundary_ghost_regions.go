package v1

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	BoundaryGhostRegionsQuery = "boundary-ghost-regions"
	BoundaryGhostRegionsPath  = Prefix + "/spatial/boundary-ghosts"
	MaxBoundaryGhostRegions   = 8
)

type BoundaryGhostRegion struct {
	ReplicaWorker  foundation.NodeID `json:"replicaWorker"`
	SupplierWorker foundation.NodeID `json:"supplierWorker"`
	SourceCell     foundation.CellID `json:"sourceCell"`
	Bounds         foundation.Bounds `json:"bounds"`
	ReplicaCount   *uint64           `json:"replicaCount,string,omitempty"`
}

type BoundaryGhostRegions struct {
	InstanceID string                `json:"instanceId"`
	WorldID    foundation.WorldID    `json:"worldId"`
	SpaceID    foundation.SpaceID    `json:"spaceId"`
	Sources    []BoundaryGhostSource `json:"sources"`
	Regions    []BoundaryGhostRegion `json:"regions"`
}

type BoundaryGhostRegionReader interface {
	BoundaryGhostRegions(context.Context, foundation.WorldID, foundation.SpaceID) (BoundaryGhostRegions, error)
}

func BoundaryGhostRegionsHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		world, space, err := ParseScope(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), spatialTileReadTimeout)
		defer cancel()
		backend, err := resolve(r.WithContext(ctx))
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(BoundaryGhostRegionReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		regions, err := reader.BoundaryGhostRegions(ctx, world, space)
		reply(w, regions, err)
	}
}

func (c *Client) BoundaryGhostRegions(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (BoundaryGhostRegions, error) {
	var out BoundaryGhostRegions
	if err := c.get(ctx, "/spatial/boundary-ghosts", scope(world, space), &out); err != nil {
		return BoundaryGhostRegions{}, err
	}
	if out.InstanceID == "" || c.instance != "" && out.InstanceID != c.instance || out.WorldID != world ||
		out.SpaceID != space || len(out.Sources) != 1 || len(out.Regions) > MaxBoundaryGhostRegions {
		return BoundaryGhostRegions{}, ErrUnavailable
	}
	source := out.Sources[0]
	if source.WorkerID == "" || source.InstanceID != out.InstanceID || source.CellID == "" || source.SampledAt == nil ||
		source.SampledAt.IsZero() || (source.Status != "complete" && source.Status != "partial") {
		return BoundaryGhostRegions{}, ErrUnavailable
	}
	seen := make(map[foundation.CellID]bool, len(out.Regions))
	complete := true
	for _, region := range out.Regions {
		if region.ReplicaWorker != source.WorkerID || region.SupplierWorker == "" || region.SourceCell == "" ||
			region.SourceCell == source.CellID || seen[region.SourceCell] || !region.Bounds.Valid() {
			return BoundaryGhostRegions{}, ErrUnavailable
		}
		seen[region.SourceCell] = true
		complete = complete && region.ReplicaCount != nil
	}
	if complete != (source.Status == "complete") {
		return BoundaryGhostRegions{}, ErrUnavailable
	}
	return out, nil
}
