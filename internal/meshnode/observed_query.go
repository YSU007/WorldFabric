package meshnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) observedCache() *meshreplica.ObservationCache {
	if existing := n.observed.Load(); existing != nil {
		return existing
	}
	cache := meshreplica.NewObservationCache(1024, min(256, max(1, n.config.CacheLimit/4)), n.config.CacheMaxAge, n.enqueueSupplierRelease)
	if journal := n.lifecycleJournal(); journal != nil {
		cache.CaptureLifecycle(func(ctx context.Context, transition meshreplica.ObservationTransition) {
			n.recordRegionalObserver(ctx, journal, transition)
		})
		if len(n.replicaEventEntities) != 0 {
			cache.CaptureReplicas(n.replicaEventEntities, func(ctx context.Context, change meshreplica.ReplicaTransition) {
				n.recordRegionalReplica(ctx, journal, change)
			})
		}
	}
	if !n.observed.CompareAndSwap(nil, cache) {
		return n.observed.Load()
	}
	if n.observationsClose.Load() {
		cache.Close()
	}
	return cache
}

// EnableRegionalReplicaEvents configures exact replica diagnostics before the Node starts serving.
func (n *Node) EnableRegionalReplicaEvents(entities []foundation.EntityID) bool {
	if len(entities) == 0 || len(entities) > 16 || n.lifecycleJournal() == nil || n.observed.Load() != nil {
		return false
	}
	n.replicaEventEntities = slices.Clone(entities)
	return true
}

func (n *Node) HasRegionalReplicaEvents() bool { return len(n.replicaEventEntities) != 0 }

func (n *Node) recordRegionalReplica(ctx context.Context, journal *runtimeevents.Journal, change meshreplica.ReplicaTransition) {
	var kind string
	switch change.Kind {
	case meshreplica.ReplicaCreated:
		kind = runtimeevents.GhostCreated
	case meshreplica.ReplicaUpdated:
		kind = runtimeevents.GhostUpdated
	case meshreplica.ReplicaRemoved:
		kind = runtimeevents.GhostRemoved
	default:
		return
	}
	ref := sha256.Sum256([]byte(n.member.Incarnation + ":" + change.LeaseID))
	traceID, spanID := telemetry.TraceIdentifiers(ctx)
	journal.Publish(runtimeevents.Event{Type: kind, At: time.Now().UTC(), Actor: n.member.Node, Cell: n.member.Cell,
		Entity: change.EntityID, Source: change.Source.Peer.Node, AuthorityCell: change.Replica.Owner,
		Epoch: change.Replica.Epoch, ViewVersion: change.Replica.Version, TopologyVersion: change.Source.Version,
		ReplicaRef: hex.EncodeToString(ref[:16]), Reason: "regional_hold", TraceID: traceID, SpanID: spanID})
}

func (n *Node) recordRegionalObserver(ctx context.Context, journal *runtimeevents.Journal, transition meshreplica.ObservationTransition) {
	var kind string
	switch transition.Kind {
	case meshreplica.ObservationEstablished:
		kind = runtimeevents.ObserverCreated
	case meshreplica.ObservationReleased:
		kind = runtimeevents.ObserverClosed
	case meshreplica.ObservationResynced:
		kind = runtimeevents.ObserverResynced
	default:
		return
	}
	// Do not disclose the trusted routing identifier in management responses.
	reference := sha256.Sum256([]byte(n.member.Incarnation + ":" + transition.ID))
	trace, span := telemetry.TraceIdentifiers(ctx)
	journal.Publish(runtimeevents.Event{Type: kind, At: time.Now().UTC(), Actor: n.member.Node, Cell: n.member.Cell,
		ObserverRef: hex.EncodeToString(reference[:16]), Reason: transition.Reason, TraceID: trace, SpanID: span})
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
	var diagnostics *mesh.ObservationReadDiagnostics
	if r.Header.Get(mesh.ObservationDiagnosticsHeader) == "1" {
		diagnostics = new(mesh.ObservationReadDiagnostics)
		if r.Header.Get(mesh.ObservationAttributionHeader) == "1" {
			diagnostics.BoundaryMembers = []foundation.EntityID{}
		}
	}
	views, err := n.queryRegionsMeasured(r.Context(), selection, attempt, diagnostics)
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
	if diagnostics != nil {
		w.Header().Set(mesh.ObservationDiagnosticsHeader, diagnostics.Header())
		w.Header().Set(mesh.ObservationReplicaBytesHeader, strconv.FormatUint(diagnostics.ReplicaResponseBytes, 10))
		if worker := mesh.ObservationWorkerHeaderValue(n.member.Node); worker != "" {
			w.Header().Set(mesh.ObservationWorkerHeader, worker)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(encoded)
}

func (n *Node) releaseObserver(w http.ResponseWriter, r *http.Request) {
	var req mesh.ObserverOperation
	if !readRequest(w, r, n.config.Secret, &req) || !n.validObserver(w, req) {
		return
	}
	if err := n.observedCache().Release(r.Context(), req); err != nil {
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
