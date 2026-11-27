package meshnode

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) supplierLeaseHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.LeasedReplicaPath, n.leasedReplica)
	mux.HandleFunc("POST "+mesh.ReleaseReplicaLeasePath, n.releaseReplicaLease)
}

func (n *Node) supplierLeaseTable() *supplierLeaseTable {
	if table := n.supplierLeases.Load(); table != nil {
		return table
	}
	table := newSupplierLeaseTable(supplierLeaseLimit)
	if !n.supplierLeases.CompareAndSwap(nil, table) {
		return n.supplierLeases.Load()
	}
	if n.observationsClose.Load() {
		table.close()
	}
	return table
}

func (n *Node) leasedReplica(w http.ResponseWriter, r *http.Request) {
	var request mesh.LeasedReplicaRequest
	if !readRequest(w, r, n.config.Secret, &request) || !n.validSupplierScope(w, request.ReplicaLeaseScope) {
		return
	}
	if !request.Replica.ValidSelection() || request.Replica.TopologyVersion != request.TopologyVersion {
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid leased replica selection")
		return
	}
	scope := request.ReplicaLeaseScope
	scope.World, scope.Space, scope.Supplier = n.config.World, n.config.Space, n.identity()
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	top, err := n.supplierLeaseTopology(ctx, scope)
	if err != nil {
		n.rejectSupplierLease(w, scope, err)
		return
	}
	shape, err := replicaLeaseShape(request.Replica)
	if err != nil {
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid leased replica selection")
		return
	}
	table := n.supplierLeaseTable()
	attempt, err := table.begin(scope, shape)
	if err != nil {
		writeSupplierLeaseError(w, err)
		return
	}
	defer table.abort(attempt)
	frame, err := n.replicaFrameAt(ctx, top, request.Replica)
	if err != nil {
		n.rejectSupplierLease(w, scope, err)
		return
	}
	if frame.Generation != scope.Supplier.Incarnation {
		n.rejectSupplierLease(w, scope, errSupplierLeaseStale)
		return
	}
	encoded, err := json.Marshal(frame)
	if err != nil || len(encoded) >= mesh.MaxBody {
		mesh.WriteError(w, http.StatusServiceUnavailable, "response_limit", "mesh response exceeds encoding limits")
		return
	}
	if _, err := n.supplierLeaseTopology(ctx, scope); err != nil {
		n.rejectSupplierLease(w, scope, err)
		return
	}
	// Admit the validated frame before returning it. An ambiguous reply
	// leaves the lease live for an idempotent release or TTL recovery.
	err = table.publish(ctx, attempt, func() bool {
		current := n.topology.Load()
		return current != nil && current.revision == scope.TopologyRevision && current.value.Version == scope.TopologyVersion
	})
	if err != nil {
		writeSupplierLeaseError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	written, _ := w.Write(encoded)
	n.load.wireBytes.Add(uint64(written))
}

func (n *Node) releaseReplicaLease(w http.ResponseWriter, r *http.Request) {
	var scope mesh.ReplicaLeaseScope
	if !readRequest(w, r, n.config.Secret, &scope) || !n.validSupplierScope(w, scope) {
		return
	}
	scope.World, scope.Space, scope.Supplier = n.config.World, n.config.Space, n.identity()
	// Allow the exact old requester to release what it held when a new
	// member or layout made the lease unservable. The lease binding
	// prevents an old release from affecting a different generation.
	if err := n.supplierLeaseTable().release(scope); err != nil {
		writeSupplierLeaseError(w, err)
		return
	}
	mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
}

func (n *Node) validSupplierScope(w http.ResponseWriter, scope mesh.ReplicaLeaseScope) bool {
	if !scope.Valid() || len(scope.Requester.Node) > 256 || len(scope.Requester.Incarnation) > 256 ||
		scope.World != n.config.World || scope.Space != n.config.Space {
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid replica lease scope")
		return false
	}
	if scope.Supplier != n.identity() || !validLeaseTime(scope, time.Now()) {
		writeSupplierLeaseError(w, errSupplierLeaseStale)
		return false
	}
	return true
}

func (n *Node) supplierLeaseTopology(ctx context.Context, scope mesh.ReplicaLeaseScope) (*meshTopology, error) {
	var top *meshTopology
	var requester, supplier mesh.Member
	if n.store != nil {
		state, from, to, err := n.store.ReplicaLeaseState(ctx, scope.Requester, scope.Supplier)
		if err != nil {
			return nil, err
		}
		requester, supplier = from, to
		top, err = n.adoptTopology(state)
		if err != nil {
			return nil, err
		}
	} else {
		members, err := n.directory.Members(ctx)
		if err != nil {
			return nil, err
		}
		for _, member := range members {
			switch member.Node {
			case scope.Requester.Node:
				requester = member
			case scope.Supplier.Node:
				supplier = member
			}
		}
		top = n.topology.Load()
	}
	if top == nil || top.revision != scope.TopologyRevision || top.value.Version != scope.TopologyVersion ||
		!leaseMemberInLayout(top, requester, scope.Requester) || !leaseMemberInLayout(top, supplier, scope.Supplier) ||
		supplier.Cell != n.member.Cell {
		return nil, errSupplierLeaseStale
	}
	return top, nil
}

func leaseMemberInLayout(top *meshTopology, member mesh.Member, expected mesh.Identity) bool {
	if member.Node != expected.Node || member.Incarnation != expected.Incarnation {
		return false
	}
	assignment, ok := top.byNode[member.Node]
	_, frozen := top.frozen[member.Cell]
	return ok && assignment.Cell == member.Cell && !frozen
}

func supplierLeaseStale(err error) bool {
	return errors.Is(err, errSupplierLeaseStale) || errors.Is(err, ErrTopologyChanging) ||
		errors.Is(err, ErrInactiveCell) || errors.Is(err, authority.ErrNoMember)
}

func (n *Node) rejectSupplierLease(w http.ResponseWriter, scope mesh.ReplicaLeaseScope, err error) {
	if supplierLeaseStale(err) {
		if table := n.supplierLeases.Load(); table != nil {
			table.revoke(scope)
		}
	}
	writeSupplierLeaseError(w, err)
}

func writeSupplierLeaseError(w http.ResponseWriter, err error) {
	switch {
	case supplierLeaseStale(err):
		mesh.WriteError(w, http.StatusConflict, mesh.ReplicaLeaseStaleCode, "replica lease no longer matches")
	case errors.Is(err, errSupplierLeaseLimit):
		mesh.WriteError(w, http.StatusTooManyRequests, mesh.ReplicaLeaseLimitCode, "replica lease capacity exhausted")
	default:
		writeResult(w, mesh.Empty{}, err)
	}
}
