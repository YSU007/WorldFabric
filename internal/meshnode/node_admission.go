package meshnode

import (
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
		if n.store == nil {
			writeResult(w, nil, ErrPersistentMode)
			return
		}
		if _, found := configuredAssignment(n.config, request.Node); found {
			writeNodeAdmission(w, mesh.NodeAdmission{}, authority.ErrConflict)
			return
		}
		admission, err := n.store.AddNode(r.Context(), request)
		writeNodeAdmission(w, admission, err)
	})
	mux.HandleFunc("POST "+mesh.NodeRetirePath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.NodeRetireRequest
		if !readRequest(w, r, n.config.AdminToken, &request) {
			return
		}
		if n.store == nil {
			writeResult(w, nil, ErrPersistentMode)
			return
		}
		placement, configured := configuredAssignment(n.config, request.Node)
		var admission mesh.NodeAdmission
		var err error
		if configured {
			admission, err = n.store.RetireConfiguredNode(r.Context(), mesh.NodeAddRequest{
				Node: placement.Node, Cell: placement.Cell, Zone: placement.Zone,
			})
		} else {
			admission, err = n.store.RetireNode(r.Context(), request.Node)
		}
		writeNodeAdmission(w, admission, err)
	})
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
