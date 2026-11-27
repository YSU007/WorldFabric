package meshnode

import (
	"encoding/json"
	"errors"
	"net/http"

	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) observedCache() *meshreplica.ObservationCache {
	if existing := n.observed.Load(); existing != nil {
		return existing
	}
	cache := meshreplica.NewObservationCache(1024, min(256, max(1, n.config.CacheLimit/4)), n.config.CacheMaxAge, n.enqueueSupplierRelease)
	if !n.observed.CompareAndSwap(nil, cache) {
		return n.observed.Load()
	}
	if n.observationsClose.Load() {
		cache.Close()
	}
	return cache
}

func (n *Node) sweepObservations() {
	if observed := n.observed.Load(); observed != nil {
		observed.Sweep(n.currentObservedSource)
	}
}

func (n *Node) currentObservedSource(source meshreplica.RegionSource) bool {
	top := n.topology.Load()
	if top == nil || top.revision != source.Revision || top.value.Version != source.Version {
		return false
	}
	members := n.members.Load()
	if members == nil {
		return false
	}
	peer, found := members.members[source.Peer.Node]
	return found && source.SameMember(peer)
}

func (n *Node) observedQueryHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.ObservedQueryPath, n.observedQuery)
	mux.HandleFunc("POST "+mesh.ObservedCandidateQueryPath, n.observedCandidateQuery)
	mux.HandleFunc("POST "+mesh.ReleaseObserverPath, n.releaseObserver)
}

func (n *Node) observedQuery(w http.ResponseWriter, r *http.Request) {
	var req mesh.ObservedQuery
	if !readRequest(w, r, n.config.Secret, &req) {
		return
	}
	n.serveObservedSelection(w, r, req.ObserverOperation, mesh.ReplicaRequest{Bounds: req.Bounds})
}

func (n *Node) observedCandidateQuery(w http.ResponseWriter, r *http.Request) {
	var req mesh.ObservedCandidateQuery
	if !readRequest(w, r, n.config.Secret, &req) {
		return
	}
	n.serveObservedSelection(w, r, req.ObserverOperation, req.Selection())
}

func (n *Node) serveObservedSelection(w http.ResponseWriter, r *http.Request, operation mesh.ObserverOperation, selection mesh.ReplicaRequest) {
	if !n.validObserver(w, operation) {
		return
	}
	if n.store != nil {
		if err := n.store.CheckMember(r.Context(), n.identity()); err != nil {
			writeResult(w, mesh.Empty{}, err)
			return
		}
	}
	attempt, err := n.observedCache().Begin(operation)
	if err != nil {
		writeObservedError(w, err)
		return
	}
	defer attempt.Abort()
	views, err := n.queryRegions(r.Context(), selection, attempt)
	if err != nil {
		writeObservedError(w, err)
		return
	}
	encoded, err := json.Marshal(views)
	if err != nil || len(encoded) >= mesh.MaxBody {
		mesh.WriteError(w, http.StatusServiceUnavailable, "response_limit", "mesh response exceeds encoding limits")
		return
	}
	if err := attempt.Commit(r.Context(), n.currentObservedSource); err != nil {
		writeObservedError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(encoded)
}

func (n *Node) releaseObserver(w http.ResponseWriter, r *http.Request) {
	var req mesh.ObserverOperation
	if !readRequest(w, r, n.config.Secret, &req) || !n.validObserver(w, req) {
		return
	}
	if err := n.observedCache().Release(req); err != nil {
		writeObservedError(w, err)
		return
	}
	mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
}

func (n *Node) validObserver(w http.ResponseWriter, req mesh.ObserverOperation) bool {
	if !req.ValidIdentity() || req.World != n.config.World || req.Space != n.config.Space {
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid regional observer scope")
		return false
	}
	return true
}

func writeObservedError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, meshreplica.ErrObservationLimit):
		mesh.WriteError(w, http.StatusTooManyRequests, mesh.ObserverLimitCode, err.Error())
	case errors.Is(err, meshreplica.ErrObservationStale):
		mesh.WriteError(w, http.StatusConflict, mesh.ObserverStaleCode, err.Error())
	default:
		writeResult(w, mesh.Empty{}, err)
	}
}
