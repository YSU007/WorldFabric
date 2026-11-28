package profile

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

var ErrConditionedUnsupported = fmt.Errorf("%w: conditioned settlement is unavailable", ErrUnavailable)

// ConditionedRuntime optionally settles a target command only while a
// different authoritative source still matches a prior observation. A replay
// of the identical operation resolves its receipt before checking the source.
type ConditionedRuntime interface {
	ObserveCommandSource(context.Context, foundation.EntityID) (entity.View, entity.ReadAnchor, error)
	ApplyConditioned(context.Context, string, entity.ConditionedCommand) error
}

var _ ConditionedRuntime = (*Local)(nil)

func (r *Local) ObserveCommandSource(ctx context.Context, id foundation.EntityID) (entity.View, entity.ReadAnchor, error) {
	return r.space.ObserveCommandSource(ctx, id)
}

func (r *Local) ApplyConditioned(ctx context.Context, id string, command entity.ConditionedCommand) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" || len(id) > maxOperationIDBytes {
		return fmt.Errorf("%w: command ID must contain 1 to %d bytes", ErrInput, maxOperationIDBytes)
	}
	if err := command.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	key := receiptKey{target: command.Command.Target, scope: applyScope, id: id}
	return r.admit(ctx, key, sha256.Sum256(data), command.Validate, func() error {
		return r.space.ApplyConditioned(ctx, command)
	})
}
