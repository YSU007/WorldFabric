package meshnode

import (
	"net/http"

	"distributed_world_engine/protocol/mesh"
)

func (n *Node) topologyHandlers(mux *http.ServeMux) {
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
		writeResult(w, topology, err)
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
}
