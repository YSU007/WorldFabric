package worker

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshnode"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (b *Backend) TopologyRetargetEnabled() bool { return b.node.SupportsStagedTopologyCancellation() }

func (b *Backend) TopologyRetarget(ctx context.Context, scope v1.ControlScope,
	command v1.TopologyRetargetRequest,
) (v1.TopologyRetargetReceipt, error) {
	if !b.TopologyRetargetEnabled() {
		return v1.TopologyRetargetReceipt{}, v1.ErrUnsupported
	}
	if err := command.Validate(); err != nil {
		return v1.TopologyRetargetReceipt{}, err
	}
	if scope.WorldID != b.id.World || scope.SpaceID != b.id.Space || scope.InstanceID != b.id.Incarnation {
		return v1.TopologyRetargetReceipt{}, v1.ErrForbidden
	}
	switch err := b.node.RetargetTopology(ctx, mesh.TopologyRetargetRequest{
		ID: command.ChangeID, FailedNode: command.FailedWorker, ReplacementNode: command.ReplacementWorker,
	}); {
	case err == nil:
		return v1.TopologyRetargetReceipt{ControlScope: scope, TopologyRetargetTarget: command.TopologyRetargetTarget,
			Outcome: "retargeted"}, nil
	case errors.Is(err, authority.ErrNotFound):
		return v1.TopologyRetargetReceipt{}, v1.ErrNotFound
	case errors.Is(err, authority.ErrConflict), errors.Is(err, authority.ErrNoMember), errors.Is(err, authority.ErrFenced),
		errors.Is(err, meshnode.ErrInactiveCell):
		return v1.TopologyRetargetReceipt{}, v1.ErrConflict
	default:
		return v1.TopologyRetargetReceipt{}, inspectError(err)
	}
}
