package meshnode

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) supplierSnapshotHandler(w http.ResponseWriter, r *http.Request) {
	var request mesh.SupplierSnapshotRequest
	if !readRequest(w, r, n.config.Secret, &request) {
		return
	}
	if n.store == nil || !n.config.DurableStickyOwnership || !n.config.ReplicaSupplierSnapshot {
		mesh.WriteError(w, http.StatusNotFound, "supplier_snapshot_unsupported", "supplier snapshots are unavailable")
		return
	}
	if request.World != n.config.World || request.Space != n.config.Space {
		writePageError(w, errPageGone)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	manifest, err := n.supplierSnapshot(ctx, request.Bounds)
	if errors.Is(err, authority.ErrSupplierSnapshotUnsupported) {
		mesh.WriteError(w, http.StatusNotFound, "supplier_snapshot_unsupported", "supplier snapshots are unavailable")
		return
	}
	writeResult(w, manifest, err)
}

func (n *Node) supplierSnapshot(ctx context.Context, bounds foundation.Bounds) (mesh.SupplierSnapshot, error) {
	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.SupplierSnapshot{}, err
	}
	if bounds != top.value.Bounds || !top.value.StickyOwnership {
		return mesh.SupplierSnapshot{}, ErrTopologyChanging
	}
	// Match the assignment order used by the sticky public query.
	assignments := top.value.Assignments
	nodes := make([]foundation.NodeID, 0, len(assignments)+1)
	for _, assignment := range assignments {
		nodes = append(nodes, assignment.Node)
	}
	entry := slices.Index(nodes, n.member.Node)
	if entry == -1 {
		entry = len(nodes)
		nodes = append(nodes, n.member.Node)
	}
	current, clusterID, suppliers, err := n.store.ReadSnapshotSuppliers(ctx, nodes)
	if err != nil {
		return mesh.SupplierSnapshot{}, err
	}
	if clusterID != n.supplierSnapshotCluster || !current.Topology.StickyOwnership || current.Revision != top.revision ||
		current.Topology.Version != top.value.Version || current.Topology.Bounds != bounds ||
		!slices.Equal(current.Topology.Assignments, assignments) || len(current.FrozenCells) != 0 {
		return mesh.SupplierSnapshot{}, ErrTopologyChanging
	}
	if suppliers[entry].Member != n.member {
		return mesh.SupplierSnapshot{}, ErrStaleAuthority
	}
	for i, assignment := range assignments {
		if suppliers[i].Cell != assignment.Cell {
			return mesh.SupplierSnapshot{}, ErrStaleAuthority
		}
	}
	return mesh.SupplierSnapshot{ClusterID: clusterID, TopologyVersion: top.value.Version,
		TopologyRevision: top.revision, Suppliers: suppliers[:len(assignments)]}, nil
}

func (n *Node) supplierObservationTopology(ctx context.Context, req mesh.ReplicaPageRequest) (*meshTopology, error) {
	if n.store == nil || !n.config.DurableStickyOwnership || !n.config.ReplicaSupplierSnapshot {
		return nil, ErrInactiveCell
	}
	fence := *req.SupplierFence
	if fence.World != n.config.World || fence.Space != n.config.Space {
		return nil, errPageGone
	}
	state, clusterID, suppliers, err := n.store.ReadSnapshotSuppliers(ctx, []foundation.NodeID{n.member.Node})
	if err != nil {
		return nil, err
	}
	if !state.Topology.StickyOwnership || clusterID != n.supplierSnapshotCluster || clusterID != fence.ClusterID || state.Revision != fence.TopologyRevision ||
		state.Topology.Version != req.TopologyVersion || state.Topology.Bounds != req.Bounds || len(state.FrozenCells) != 0 ||
		suppliers[0].Revision != fence.MemberRevision || suppliers[0].Member != n.member {
		return nil, errPageGone
	}
	top, err := n.adoptTopology(state)
	if err != nil {
		return nil, err
	}
	if top.revision != state.Revision {
		return nil, errPageGone
	}
	return top, ctx.Err()
}
