package worker

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshnode"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) EntityDespawnEnabled() bool { return b.node.SupportsEntityDespawn() }

func (b *Backend) EntityDespawn(ctx context.Context, target v1.ControlScope, request v1.EntityDespawnRequest) (v1.EntityDespawnReceipt, error) {
	if !b.EntityDespawnEnabled() {
		return v1.EntityDespawnReceipt{}, v1.ErrUnsupported
	}
	if err := request.Validate(); err != nil {
		return v1.EntityDespawnReceipt{}, err
	}
	if target.WorldID != b.id.World || target.SpaceID != b.id.Space || target.InstanceID != b.id.Incarnation {
		return v1.EntityDespawnReceipt{}, v1.ErrForbidden
	}
	result, err := b.node.DespawnEntity(ctx, meshnode.EntityDespawn{
		RequestID: request.RequestID, Entity: request.EntityID, Worker: request.Worker, Cell: request.Cell,
		Epoch: request.ExpectedEpoch, Version: request.ExpectedVersion,
	})
	switch {
	case errors.Is(err, entity.ErrInvalid):
		return v1.EntityDespawnReceipt{}, v1.ErrBadQuery
	case errors.Is(err, entity.ErrVersionConflict), errors.Is(err, meshnode.ErrStaleAuthority),
		errors.Is(err, authority.ErrConflict), errors.Is(err, authority.ErrFrozen), errors.Is(err, authority.ErrFenced):
		return v1.EntityDespawnReceipt{}, v1.ErrConflict
	case err != nil:
		return v1.EntityDespawnReceipt{}, inspectError(err)
	}
	return v1.EntityDespawnReceipt{ControlScope: target, EntityDespawnTarget: request.EntityDespawnTarget,
		RequestID: request.RequestID, Outcome: "despawned", Revision: result.Revision}, nil
}
