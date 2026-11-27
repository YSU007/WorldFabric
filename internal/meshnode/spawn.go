package meshnode

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) keyedSpawnHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.KeyedSpawnPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.KeyedSpawnRequest
		if readRequest(w, r, n.config.Secret, &request) {
			result, err := n.keyedSpawn(r.Context(), request)
			writeResult(w, result, err)
		}
	})
	mux.HandleFunc("POST "+mesh.KeyedSpawnLookupPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.KeyedSpawnRequest
		if readRequest(w, r, n.config.Secret, &request) {
			result, err := n.lookupKeyedSpawn(r.Context(), request)
			writeResult(w, result, err)
		}
	})
}

func (n *Node) lookupKeyedSpawn(ctx context.Context, request mesh.KeyedSpawnRequest) (mesh.KeyedSpawnResult, error) {
	if n.store == nil {
		return mesh.KeyedSpawnResult{}, ErrPersistentMode
	}
	if err := request.Validate(); err != nil {
		return mesh.KeyedSpawnResult{}, err
	}
	key := authority.SpawnKey{Scope: mesh.KeyedSpawnScope, ID: request.ID}
	id, found, err := n.store.LookupSpawn(ctx, key, request.Spec)
	return mesh.KeyedSpawnResult{Entity: id, Replayed: found}, err
}

func (n *Node) keyedSpawn(ctx context.Context, request mesh.KeyedSpawnRequest) (mesh.KeyedSpawnResult, error) {
	prior, err := n.lookupKeyedSpawn(ctx, request)
	if err != nil || prior.Replayed {
		return prior, err
	}
	if err := n.requireSpawnAssignment(ctx, request.Spec.Position); err != nil {
		return mesh.KeyedSpawnResult{}, err
	}
	key := authority.SpawnKey{Scope: mesh.KeyedSpawnScope, ID: request.ID}
	record, replayed, err := n.store.CreateKeyed(ctx, n.identity(), key, request.Spec)
	if err != nil {
		return mesh.KeyedSpawnResult{}, err
	}
	if !replayed {
		if err := n.install(record); err != nil {
			return mesh.KeyedSpawnResult{}, err
		}
	}
	return mesh.KeyedSpawnResult{Entity: record.Authority.Entity, Replayed: replayed}, nil
}

func (n *Node) requireSpawnAssignment(ctx context.Context, pos foundation.Vec2) error {
	top, err := n.currentTopology(ctx)
	if err != nil {
		return err
	}
	if !top.value.Bounds.Owns(pos) {
		return world.ErrOutOfWorld
	}
	assignment, err := n.activeAssignment(top)
	if err != nil {
		return err
	}
	if !assignment.Bounds.Owns(pos) {
		return ErrStaleAuthority
	}
	return nil
}
