package worker

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (b *Backend) NodeDrainEnabled() bool { return b.node.SupportsNodeDrain() }

func (b *Backend) NodeDrain(ctx context.Context, target v1.ControlScope, request v1.NodeDrainRequest) (v1.NodeDrainReceipt, error) {
	if !b.NodeDrainEnabled() {
		return v1.NodeDrainReceipt{}, v1.ErrUnsupported
	}
	if err := request.Validate(); err != nil {
		return v1.NodeDrainReceipt{}, err
	}
	if target.WorldID != b.id.World || target.SpaceID != b.id.Space || target.InstanceID != b.id.Incarnation {
		return v1.NodeDrainReceipt{}, v1.ErrForbidden
	}
	result, err := b.node.DrainNode(ctx, mesh.NodeDrainRequest{
		RequestID: request.RequestID, ExpectedVersion: request.ExpectedVersion,
		SourceNode: request.SourceWorker, SourceCell: request.SourceCell,
		TargetNode: request.TargetWorker, TargetCell: request.TargetCell,
	})
	switch {
	case errors.Is(err, entity.ErrInvalid):
		return v1.NodeDrainReceipt{}, v1.ErrBadQuery
	case errors.Is(err, authority.ErrTopologyCanceled), errors.Is(err, authority.ErrConflict), errors.Is(err, authority.ErrFrozen):
		return v1.NodeDrainReceipt{}, v1.ErrConflict
	case err != nil:
		return v1.NodeDrainReceipt{}, inspectError(err)
	}
	return v1.NodeDrainReceipt{
		ControlScope: target, NodeDrainTarget: request.NodeDrainTarget, RequestID: request.RequestID,
		ChangeID: result.ChangeID, Outcome: "drained", TopologyVersion: result.Version,
	}, nil
}
