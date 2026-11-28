package meshnode

import (
	"errors"
	"net/http"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) topologyHandlers(mux *http.ServeMux) {
	n.nodeAdmissionHandlers(mux)
	mux.HandleFunc("GET /v3/topology", func(w http.ResponseWriter, r *http.Request) {
		if !mesh.Authorized(r, n.config.AdminToken) {
			mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "admin authorization required")
			return
		}
		topology, err := n.Topology(r.Context())
		writeResult(w, topology, err)
	})
	mux.HandleFunc("POST /v3/topology", func(w http.ResponseWriter, r *http.Request) {
		var plan mesh.TopologyPlan
		if !readRequest(w, r, n.config.AdminToken, &plan) {
			return
		}
		topology, err := n.ApplyTopology(r.Context(), plan)
		writeTopologyControlResult(w, topology, err)
	})
	mux.HandleFunc("GET "+mesh.TopologyProgressPath, func(w http.ResponseWriter, r *http.Request) {
		if !mesh.Authorized(r, n.config.AdminToken) {
			mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "admin authorization required")
			return
		}
		if n.store == nil {
			writeResult(w, nil, ErrPersistentMode)
			return
		}
		progress, err := n.store.TopologyProgress(r.Context())
		writeTopologyControlResult(w, progress, err)
	})
	mux.HandleFunc("POST "+mesh.TopologyCancelPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.TopologyCancelRequest
		if !readRequest(w, r, n.config.AdminToken, &request) {
			return
		}
		if request.ID == "" {
			mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "change ID is required")
			return
		}
		if n.store == nil {
			writeResult(w, nil, ErrPersistentMode)
			return
		}
		writeTopologyControlResult(w, mesh.Empty{}, n.store.CancelTopology(r.Context(), request.ID))
	})
	mux.HandleFunc("POST "+mesh.TopologyRetargetPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.TopologyRetargetRequest
		if !readRequest(w, r, n.config.AdminToken, &request) {
			return
		}
		if request.ID == "" || request.FailedNode == "" || request.ReplacementNode == "" || request.FailedNode == request.ReplacementNode {
			mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "change ID and distinct NodeIDs are required")
			return
		}
		writeTopologyControlResult(w, mesh.Empty{}, n.retargetTopology(r.Context(), request))
	})
	mux.HandleFunc("POST /v3/rebalance", func(w http.ResponseWriter, r *http.Request) {
		var empty mesh.Empty
		if !readRequest(w, r, n.config.AdminToken, &empty) {
			return
		}
		topology, err := n.Rebalance(r.Context())
		writeResult(w, topology, err)
	})
	mux.HandleFunc("POST /internal/v3/load", func(w http.ResponseWriter, r *http.Request) {
		var empty mesh.Empty
		if !readRequest(w, r, n.config.Secret, &empty) {
			return
		}
		writeResult(w, n.loadReport(), nil)
	})
	mux.HandleFunc("POST "+provedLoadPath, func(w http.ResponseWriter, r *http.Request) {
		var empty mesh.Empty
		if !readRequest(w, r, n.config.Secret, &empty) {
			return
		}
		report, err := n.provedLoad(r.Context())
		writeResult(w, report, err)
	})
}

func writeTopologyControlResult(w http.ResponseWriter, value any, err error) {
	switch {
	case errors.Is(err, authority.ErrNotFound):
		mesh.WriteError(w, http.StatusNotFound, "topology_change_not_found", "no active topology change matches the request")
	case errors.Is(err, authority.ErrTopologyCanceled):
		mesh.WriteError(w, http.StatusConflict, "topology_change_canceled", "the topology change was canceled")
	default:
		writeResult(w, value, err)
	}
}
