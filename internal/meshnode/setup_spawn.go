package meshnode

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) setupSpawnHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.SetupPreparePath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.SetupPrepareRequest
		if !n.readSetupRequest(w, r, &req) {
			return
		}
		ctx := r.Context()
		cluster, err := n.checkSetupScope(ctx, req.World, req.Space)
		if err == nil {
			err = n.store.PrepareSetupSpawn(ctx, n.identity(), req)
		}
		writeResult(w, mesh.SetupPrepareResult{ClusterID: cluster}, err)
	})
	mux.HandleFunc("POST "+mesh.SetupSpawnPath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.SetupSpawnRequest
		if !n.readSetupRequest(w, r, &req) {
			return
		}
		ctx := r.Context()
		cluster, err := n.checkSetupScope(ctx, req.World, req.Space)
		if err == nil && cluster != req.ClusterID {
			err = ErrStaleAuthority
		}
		var result mesh.SetupSpawnResult
		if err == nil {
			result, err = n.store.CreateSetupBatch(ctx, n.identity(), req)
		}
		writeResult(w, result, err)
	})
	mux.HandleFunc("POST "+mesh.SetupProjectionPath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.SetupProjectionRequest
		if !n.readSetupRequest(w, r, &req) {
			return
		}
		ctx := r.Context()
		cluster, err := n.checkSetupScope(ctx, req.World, req.Space)
		var sealed int64
		if err == nil {
			sealed, err = n.store.SetupSealedRevision(ctx, req.Run)
		}
		progress := n.setupProjectedRevision.Load()
		result := mesh.SetupProjectionResult{Node: n.member.Node, Cell: n.member.Cell, ClusterID: cluster,
			SealedRevision: sealed, Revision: progress}
		writeResult(w, result, err)
	})
}

func (n *Node) readSetupRequest(w http.ResponseWriter, r *http.Request, dest any) bool {
	if !mesh.AuthorizedSetup(r, n.config.Secret, n.config.AdminToken) {
		mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "setup requires mesh peer and admin credentials")
		return false
	}
	if err := mesh.Decode(w, r, dest); err != nil {
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid mesh setup request")
		return false
	}
	return true
}

func (n *Node) checkSetupScope(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (uint64, error) {
	if n.store == nil || n.workIndex == nil {
		return 0, ErrPersistentMode
	}
	if world != n.config.World || space != n.config.Space {
		return 0, ErrStaleAuthority
	}
	_, cluster, suppliers, err := n.store.ReadSnapshotSuppliers(ctx, []foundation.NodeID{n.member.Node})
	if err != nil {
		return 0, err
	}
	if cluster != n.supplierSnapshotCluster || suppliers[0].Member != n.member {
		return 0, ErrStaleAuthority
	}
	return cluster, nil
}
