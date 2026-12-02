package meshnode

import (
	"context"
	"errors"
	"net/http"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
		defer cancel()
		if err := n.ready(ctx); err != nil {
			mesh.WriteError(w, http.StatusServiceUnavailable, "not_ready", "required authority is unavailable")
			return
		}
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
	})
	mux.HandleFunc("POST /v1/spawn", func(w http.ResponseWriter, r *http.Request) {
		var spec entity.Spec
		if !readRequest(w, r, n.config.ClientToken, &spec) {
			return
		}
		a, err := n.Spawn(r.Context(), spec)
		writeResult(w, a, err)
	})
	mux.HandleFunc("POST /v1/apply", func(w http.ResponseWriter, r *http.Request) {
		var command entity.Command
		if !readRequest(w, r, n.config.ClientToken, &command) {
			return
		}
		writeResult(w, mesh.Empty{}, n.Apply(r.Context(), command))
	})
	mux.HandleFunc("POST /v1/query", func(w http.ResponseWriter, r *http.Request) {
		var bounds foundation.Bounds
		if !readRequest(w, r, n.config.ClientToken, &bounds) {
			return
		}
		views, err := n.Query(r.Context(), bounds)
		writeResult(w, views, err)
	})
	mux.HandleFunc("POST "+mesh.CandidateQueryPath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.CandidatePageRequest
		if !readRequest(w, r, n.config.Secret, &req) {
			return
		}
		if req.PageCursor != (mesh.PageCursor{}) {
			writePageError(w, errBadPage)
			return
		}
		views, err := n.querySelected(r.Context(), req.Selection())
		writeResult(w, views, err)
	})
	mux.HandleFunc("POST /internal/v1/apply", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedCommand
		if !readRequest(w, r, n.config.Secret, &request) {
			return
		}
		writeResult(w, mesh.Empty{}, n.applyLocal(r.Context(), request))
	})
	mux.HandleFunc("POST /internal/v1/replica", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.ReplicaRequest
		if !readRequest(w, r, n.config.Secret, &request) {
			return
		}
		frame, err := n.replicaFrame(r.Context(), request)
		if err != nil {
			writeResult(w, mesh.Empty{}, err)
			return
		}
		n.load.wireBytes.Add(uint64(mesh.WriteJSON(w, http.StatusOK, frame)))
	})
	n.authorityHandlers(mux)
	n.offloadHandlers(mux)
	n.topologyHandlers(mux)
	n.profileHandlers(mux)
	n.keyedSpawnHandlers(mux)
	if n.config.DurableSetupSpawnBatch {
		n.setupSpawnHandlers(mux)
	}
	n.pendingJoinHandlers(mux)
	n.planHandlers(mux)
	n.chunkHandlers(mux)
	n.observationHandlers(mux)
	n.observedQueryHandlers(mux)
	n.supplierLeaseHandlers(mux)
	return mux
}

func (n *Node) replicaFrame(ctx context.Context, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	if !request.ValidSelection() {
		return mesh.ReplicaFrame{}, interest.ErrRegion
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.ReplicaFrame{}, err
	}
	if request.TopologyVersion != 0 && request.TopologyVersion != top.value.Version {
		return mesh.ReplicaFrame{}, ErrTopologyChanging
	}
	frame, err := n.replicaFrameAt(ctx, top, request)
	if err != nil {
		return mesh.ReplicaFrame{}, err
	}
	if n.store != nil {
		if err := n.requireProjectionTopology(ctx, top.revision); err != nil {
			return mesh.ReplicaFrame{}, err
		}
		if top.value.StickyOwnership {
			if err := n.store.CheckMember(ctx, n.identity()); err != nil {
				return mesh.ReplicaFrame{}, err
			}
		}
	}
	return frame, nil
}

func (n *Node) replicaFrameAt(ctx context.Context, top *meshTopology, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	if _, err := n.activeAssignment(top); err != nil {
		return mesh.ReplicaFrame{}, err
	}
	if err := n.hydrateTopology(ctx, top); err != nil {
		return mesh.ReplicaFrame{}, err
	}
	frame, indexed, err := n.feed.FrameWithSelection(request)
	if err == nil && frame.Reset {
		n.load.replicaResetSelection.record(indexed)
	}
	return frame, err
}

func readRequest(w http.ResponseWriter, r *http.Request, secret string, dest any) bool {
	if !mesh.Authorized(r, secret) {
		mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid authorization")
		return false
	}
	if err := mesh.Decode(w, r, dest); err != nil {
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid mesh request")
		return false
	}
	return true
}

func writeResult(w http.ResponseWriter, value any, err error) {
	if err == nil {
		mesh.WriteJSON(w, http.StatusOK, value)
		return
	}
	var forwarded *mesh.HTTPError
	switch {
	case errors.Is(err, ErrPeerUnavailable), errors.Is(err, meshdir.ErrUnavailable),
		errors.Is(err, authority.ErrNoMember), errors.Is(err, authoritykv.ErrUnavailable), errors.Is(err, authoritykv.ErrResultUnknown):
		mesh.WriteError(w, http.StatusServiceUnavailable, "unavailable", "required mesh authority or region unavailable")
	case errors.Is(err, authority.ErrJoinExpired):
		mesh.WriteError(w, http.StatusGone, mesh.JoinExpiredCode, "pending join expired")
	case errors.Is(err, entity.ErrNotFound), errors.Is(err, meshdir.ErrNotFound), errors.Is(err, authority.ErrNotFound):
		mesh.WriteError(w, http.StatusNotFound, "entity_not_found", "entity unavailable")
	case errors.Is(err, entity.ErrVersionConflict):
		mesh.WriteError(w, http.StatusConflict, "version_conflict", err.Error())
	case errors.Is(err, authority.ErrOperationConflict):
		mesh.WriteError(w, http.StatusConflict, "operation_conflict", "operation ID conflicts with a previous request")
	case errors.Is(err, authority.ErrFrozen):
		mesh.WriteError(w, http.StatusConflict, "authority_migrating", "entity is completing an authority change")
	case errors.Is(err, ErrStaleAuthority), errors.Is(err, meshdir.ErrConflict), errors.Is(err, ErrInactiveCell),
		errors.Is(err, ErrTopologyChanging), errors.Is(err, authority.ErrFenced),
		errors.Is(err, authority.ErrConflict):
		mesh.WriteError(w, http.StatusConflict, "stale_authority", "authority no longer matches")
	case errors.Is(err, world.ErrOutOfWorld), errors.Is(err, entity.ErrInvalid), errors.Is(err, interest.ErrRegion):
		mesh.WriteError(w, http.StatusBadRequest, "invalid_input", err.Error())
	case errors.Is(err, authority.ErrTopologyLimit):
		mesh.WriteError(w, http.StatusUnprocessableEntity, "topology_limit", err.Error())
	case errors.Is(err, authority.ErrStickyOffloadRequired):
		mesh.WriteError(w, http.StatusNotImplemented, "sticky_offload_required", err.Error())
	case errors.Is(err, authority.ErrStickyMergeNotDrained):
		mesh.WriteError(w, http.StatusConflict, "sticky_merge_not_drained", err.Error())
	case errors.Is(err, authority.ErrStickyFixedLayout):
		mesh.WriteError(w, http.StatusNotImplemented, "sticky_fixed_layout", err.Error())
	case errors.Is(err, ErrTimerCapacity):
		mesh.WriteError(w, http.StatusTooManyRequests, "timer_limit", err.Error())
	case errors.Is(err, ErrPersistentMode):
		mesh.WriteError(w, http.StatusNotImplemented, "persistent_mode_required", err.Error())
	case errors.As(err, &forwarded):
		mesh.WriteError(w, forwarded.Status, forwarded.Code, forwarded.Message)
	default:
		mesh.WriteError(w, http.StatusServiceUnavailable, "mesh_failure", "mesh operation unavailable")
	}
}
