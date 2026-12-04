package worker

import (
	"context"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (b *Backend) NodeRetirementEnabled() bool { return b.node.SupportsNodeAdmission() }

func (b *Backend) NodeRetirement(ctx context.Context, target v1.ControlScope,
	command v1.NodeRetirementRequest,
) (v1.NodeRetirementReceipt, error) {
	if !b.NodeRetirementEnabled() {
		return v1.NodeRetirementReceipt{}, v1.ErrUnsupported
	}
	if err := command.Validate(); err != nil {
		return v1.NodeRetirementReceipt{}, err
	}
	if target.InstanceID != b.id.Incarnation || target.WorldID != b.id.World || target.SpaceID != b.id.Space {
		return v1.NodeRetirementReceipt{}, v1.ErrForbidden
	}
	admission, err := b.node.RetireNode(ctx, mesh.NodeRetireRequest{Node: command.WorkerID})
	if err != nil {
		return v1.NodeRetirementReceipt{}, workerPlacementError(err)
	}
	if !admission.Retired || admission.Node != command.WorkerID || admission.Cell == "" {
		return v1.NodeRetirementReceipt{}, v1.ErrUnavailable
	}
	return v1.NodeRetirementReceipt{ControlScope: target, NodeAdmissionTarget: v1.NodeAdmissionTarget{
		WorkerID: admission.Node, CellID: admission.Cell, Zone: admission.Zone,
	}, RequestID: command.RequestID, Outcome: "retired"}, nil
}
