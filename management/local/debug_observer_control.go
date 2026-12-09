package local

import (
	"context"

	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/internal/debugobs"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) DebugObserverControlEnabled() bool {
	if !b.debugControl.Active() {
		return false
	}
	for _, id := range b.world.SpaceIDs() {
		space, _ := b.world.Space(id)
		if space.DebugObserversEnabled() {
			return true
		}
	}
	return false
}

func (b *Backend) ManageDebugObserver(ctx context.Context, target v1.ControlScope, command v1.DebugObserverCommand) (v1.DebugObserverReceipt, error) {
	if err := command.Validate(); err != nil {
		return v1.DebugObserverReceipt{}, err
	}
	if target.InstanceID != b.instance {
		return v1.DebugObserverReceipt{}, v1.ErrNotFound
	}
	space, err := b.space(target.WorldID, target.SpaceID)
	if err != nil {
		return v1.DebugObserverReceipt{}, err
	}
	m := b.debugControl
	if m == nil || !space.DebugObserversEnabled() {
		return v1.DebugObserverReceipt{}, v1.ErrUnsupported
	}
	// The authenticated Management policy applies only to this diagnostic cursor.
	receipt, err := m.Manage(ctx, target, command, func(ctx context.Context, anchor world.ObserverAnchor, config world.ObserverConfiguration) (debugobs.Cursor, error) {
		return space.NewDebugObserver(ctx, anchor, config, func(world.EntityInspection) bool { return true })
	}, v1.DebugObserverLogicalEntities)
	if err != nil {
		return v1.DebugObserverReceipt{}, debugobs.ManagementError(err)
	}
	return receipt, nil
}
