package worker

import (
	"context"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) BoundaryGhosts(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID,
) (v1.BoundaryGhosts, error) {
	if world != b.id.World || space != b.id.Space {
		return v1.BoundaryGhosts{}, v1.ErrNotFound
	}
	if !b.node.HasBoundaryGhostDiagnostics() {
		return v1.BoundaryGhosts{}, v1.ErrUnsupported
	}
	data, err := b.node.InspectBoundaryGhosts(ctx, id)
	if err != nil {
		return v1.BoundaryGhosts{}, inspectError(err)
	}
	status := "partial"
	if data.Complete {
		status = "complete"
	}
	out := v1.BoundaryGhosts{InstanceID: b.id.Incarnation, WorldID: world, SpaceID: space, EntityID: id,
		Sources: []v1.BoundaryGhostSource{{WorkerID: b.id.Worker, InstanceID: b.id.Incarnation, CellID: data.ReplicaCell,
			SampledAt: &data.SampledAt, Status: status}},
		Replicas: make([]v1.BoundaryGhost, 0, len(data.Replicas))}
	for _, item := range data.Replicas {
		out.Replicas = append(out.Replicas, v1.BoundaryGhost{
			Ghost:         v1.Ghost{ReplicaCell: data.ReplicaCell, SourceCell: item.Owner, Epoch: item.Epoch, ViewVersion: item.ViewVersion},
			ReplicaWorker: b.id.Worker, SupplierWorker: item.Supplier,
		})
	}
	return out, nil
}

func (b *Backend) BoundaryGhostRegions(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.BoundaryGhostRegions, error) {
	if world != b.id.World || space != b.id.Space {
		return v1.BoundaryGhostRegions{}, v1.ErrNotFound
	}
	if !b.node.HasBoundaryGhostDiagnostics() {
		return v1.BoundaryGhostRegions{}, v1.ErrUnsupported
	}
	sample, err := b.node.InspectBoundaryGhostRegions(ctx)
	if err != nil {
		return v1.BoundaryGhostRegions{}, inspectError(err)
	}
	status := "partial"
	if sample.Complete {
		status = "complete"
	}
	out := v1.BoundaryGhostRegions{InstanceID: b.id.Incarnation, WorldID: world, SpaceID: space,
		Sources: []v1.BoundaryGhostSource{{WorkerID: b.id.Worker, InstanceID: b.id.Incarnation,
			CellID: sample.ReplicaCell, SampledAt: &sample.SampledAt, Status: status}},
		Regions: make([]v1.BoundaryGhostRegion, 0, len(sample.Regions))}
	for _, region := range sample.Regions {
		out.Regions = append(out.Regions, v1.BoundaryGhostRegion{ReplicaWorker: b.id.Worker, SupplierWorker: region.Supplier,
			SourceCell: region.SourceCell, Bounds: region.Bounds, ReplicaCount: region.Count})
	}
	return out, nil
}
