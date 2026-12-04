package worker

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (b *Backend) NodeAdmissionEnabled() bool { return b.node.SupportsNodeAdmission() }

func (b *Backend) NodeAdmission(ctx context.Context, target v1.ControlScope,
	command v1.NodeAdmissionRequest,
) (v1.NodeAdmissionReceipt, error) {
	if !b.NodeAdmissionEnabled() {
		return v1.NodeAdmissionReceipt{}, v1.ErrUnsupported
	}
	if err := command.Validate(); err != nil {
		return v1.NodeAdmissionReceipt{}, err
	}
	if target.InstanceID != b.id.Incarnation || target.WorldID != b.id.World || target.SpaceID != b.id.Space {
		return v1.NodeAdmissionReceipt{}, v1.ErrForbidden
	}
	admission, err := b.node.AdmitNode(ctx, mesh.NodeAddRequest{Node: command.WorkerID, Cell: command.CellID, Zone: command.Zone})
	if err != nil {
		return v1.NodeAdmissionReceipt{}, workerPlacementError(err)
	}
	if admission.Retired || admission.Node != command.WorkerID || admission.Cell != command.CellID || admission.Zone != command.Zone {
		return v1.NodeAdmissionReceipt{}, v1.ErrUnavailable
	}
	return v1.NodeAdmissionReceipt{ControlScope: target, NodeAdmissionTarget: command.NodeAdmissionTarget,
		RequestID: command.RequestID, Outcome: "admitted"}, nil
}

func workerPlacementError(err error) error {
	switch {
	case errors.Is(err, authority.ErrNodeAdmission):
		return v1.ErrBadQuery
	case errors.Is(err, authority.ErrNotFound):
		return v1.ErrNotFound
	case errors.Is(err, authority.ErrStickyFixedLayout):
		return v1.ErrUnsupported
	case errors.Is(err, authority.ErrConflict), errors.Is(err, authority.ErrFenced):
		return v1.ErrConflict
	default:
		return inspectError(err)
	}
}
