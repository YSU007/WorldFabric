package profilemesh

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

// SpawnKeyed uses the peer-only spawn receipt. A subsequent call with this
// ID and Spec can resolve the result through any configured live Worker.
func (r *Runtime) SpawnKeyed(ctx context.Context, id string, spec entity.Spec) (foundation.EntityID, error) {
	request := mesh.KeyedSpawnRequest{ID: id, Spec: spec}
	if err := request.Validate(); err != nil {
		return 0, err
	}
	if prior, err := r.lookupKeyedSpawn(ctx, request); err != nil || prior != 0 {
		return prior, err
	}
	member, err := r.spawnMember(ctx, spec.Position)
	if err != nil {
		return 0, err
	}
	var result mesh.KeyedSpawnResult
	err = mesh.Call(ctx, r.client, member.Endpoint, mesh.KeyedSpawnPath, r.internal, request, &result)
	if err == nil && result.Entity != 0 {
		return result.Entity, nil
	}
	if err == nil {
		err = fmt.Errorf("%w: spawn response has no entity", ErrUnavailable)
	}
	spawnErr := mapError(err)
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
		switch status.Code {
		case "stale_authority", "authority_migrating":
			spawnErr = fmt.Errorf("%w: %w", ErrUnavailable, status)
		default:
			return 0, spawnErr
		}
	}
	if ctx.Err() == nil {
		prior, lookupErr := r.lookupKeyedSpawn(ctx, request)
		if prior != 0 {
			return prior, nil
		}
		if lookupErr != nil {
			return 0, errors.Join(spawnErr, lookupErr)
		}
	}
	return 0, spawnErr
}

func (r *Runtime) lookupKeyedSpawn(ctx context.Context, request mesh.KeyedSpawnRequest) (foundation.EntityID, error) {
	returned := mesh.KeyedSpawnResult{}
	err := r.call(ctx, mesh.KeyedSpawnLookupPath, r.internal, request, &returned)
	if err != nil {
		return 0, err
	}
	if returned.Replayed != (returned.Entity != 0) {
		return 0, fmt.Errorf("%w: invalid spawn lookup response", ErrUnavailable)
	}
	return returned.Entity, nil
}
