package worker

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) ControlEnabled() bool { return b.node.SupportsStagedTopologyCancellation() }

func (b *Backend) Control(ctx context.Context, target v1.ControlScope, request v1.ControlRequest) (v1.ControlReceipt, error) {
	if !b.ControlEnabled() {
		return v1.ControlReceipt{}, v1.ErrUnsupported
	}
	if err := request.Validate(); err != nil {
		return v1.ControlReceipt{}, err
	}
	if target.WorldID != b.id.World || target.SpaceID != b.id.Space || target.InstanceID != b.id.Incarnation {
		return v1.ControlReceipt{}, v1.ErrForbidden
	}
	switch err := b.node.CancelTopology(ctx, request.Change); {
	case err == nil:
		return v1.ControlReceipt{ControlScope: target, Action: request.Action, Change: request.Change, Outcome: "canceled"}, nil
	case errors.Is(err, authority.ErrNotFound):
		return v1.ControlReceipt{}, v1.ErrNotFound
	case errors.Is(err, authority.ErrConflict):
		return v1.ControlReceipt{}, v1.ErrConflict
	default:
		return v1.ControlReceipt{}, inspectError(err)
	}
}

func (b *Backend) TopologyProgress(ctx context.Context, target v1.ControlScope) (v1.TopologyProgress, error) {
	if !b.ControlEnabled() {
		return v1.TopologyProgress{}, v1.ErrUnsupported
	}
	if target.WorldID != b.id.World || target.SpaceID != b.id.Space || target.InstanceID != b.id.Incarnation {
		return v1.TopologyProgress{}, v1.ErrForbidden
	}
	progress, err := b.node.TopologyProgress(ctx)
	if errors.Is(err, authority.ErrNotFound) {
		return v1.TopologyProgress{}, v1.ErrNotFound
	}
	if err != nil {
		return v1.TopologyProgress{}, inspectError(err)
	}
	return v1.TopologyProgress{ControlScope: target, ChangeID: progress.ID, ExpectedVersion: progress.ExpectedVersion,
		Phase: progress.Phase, Processed: progress.Processed, StartedAt: progress.StartedAt}, nil
}
