package meshnode

import (
	"context"
	"errors"
	"net/http"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) nodeAdmissionHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.NodeAddPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.NodeAddRequest
		if !readRequest(w, r, n.config.AdminToken, &request) {
			return
		}
		admission, err := n.AdmitNode(r.Context(), request)
		writeNodeAdmission(w, admission, err)
	})
	mux.HandleFunc("POST "+mesh.NodeRetirePath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.NodeRetireRequest
		if !readRequest(w, r, n.config.AdminToken, &request) {
			return
		}
		admission, err := n.RetireNode(r.Context(), request)
		writeNodeAdmission(w, admission, err)
	})
}

// SupportsNodeAdmission reports whether this durable layout allows new Worker reservations.
func (n *Node) SupportsNodeAdmission() bool {
	return n.store != nil && (!n.config.DurableStickyOwnership || n.config.DurableStickyResize)
}

// AdmitNode reserves one Worker placement through the durable authority protocol.
func (n *Node) AdmitNode(ctx context.Context, request mesh.NodeAddRequest) (mesh.NodeAdmission, error) {
	if n.store == nil {
		return mesh.NodeAdmission{}, ErrPersistentMode
	}
	if _, found := configuredAssignment(n.config, request.Node); found {
		return mesh.NodeAdmission{}, authority.ErrConflict
	}
	return n.store.AddNode(ctx, request)
}

// RetireNode permanently fences an unassigned, detached Worker through the durable authority protocol.
func (n *Node) RetireNode(ctx context.Context, request mesh.NodeRetireRequest) (mesh.NodeAdmission, error) {
	if n.store == nil {
		return mesh.NodeAdmission{}, ErrPersistentMode
	}
	if placement, configured := configuredAssignment(n.config, request.Node); configured {
		return n.store.RetireConfiguredNode(ctx, mesh.NodeAddRequest{Node: placement.Node, Cell: placement.Cell, Zone: placement.Zone})
	}
	return n.store.RetireNode(ctx, request.Node)
}

func writeNodeAdmission(w http.ResponseWriter, admission mesh.NodeAdmission, err error) {
	switch {
	case errors.Is(err, authority.ErrNodeAdmission):
		mesh.WriteError(w, http.StatusBadRequest, "invalid_node_admission", "valid node, cell and optional zone are required")
	case errors.Is(err, authority.ErrNotFound):
		mesh.WriteError(w, http.StatusNotFound, "node_admission_not_found", "node is not configured or admitted")
	case errors.Is(err, authority.ErrFenced):
		mesh.WriteError(w, http.StatusConflict, "node_retired", "node ID was permanently retired")
	case errors.Is(err, authority.ErrConflict):
		mesh.WriteError(w, http.StatusConflict, "node_admission_conflict", "node admission or current placement conflicts")
	default:
		writeResult(w, admission, err)
	}
}
