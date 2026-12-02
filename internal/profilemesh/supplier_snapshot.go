package profilemesh

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const supplierSnapshotParallelism = 4

var errSupplierSnapshotUnsupported = errors.New("supplier snapshot unavailable on the configured ingress")

func (r *Runtime) querySupplierSnapshot(ctx context.Context, entry string, bounds foundation.Bounds) ([]entity.View, error) {
	request := mesh.SupplierSnapshotRequest{World: r.world, Space: r.space, Bounds: bounds}
	var manifest mesh.SupplierSnapshot
	err := mesh.Call(ctx, r.guardClient, entry, mesh.SupplierSnapshotPath, r.internal, request, &manifest)
	if mesh.ObservationUnsupported(err) {
		return nil, errSupplierSnapshotUnsupported
	}
	if err != nil {
		return nil, err
	}
	if manifest.ClusterID == 0 || manifest.TopologyVersion == 0 || manifest.TopologyRevision <= 0 ||
		len(manifest.Suppliers) == 0 || len(manifest.Suppliers) > mesh.MaxStickyAssignments {
		return nil, mesh.ErrObservationLimits
	}
	endpoints := make(map[string]struct{}, len(manifest.Suppliers))
	nodes := make(map[foundation.NodeID]struct{}, len(manifest.Suppliers))
	cells := make(map[foundation.CellID]struct{}, len(manifest.Suppliers))
	for _, supplier := range manifest.Suppliers {
		_, sameEndpoint := endpoints[supplier.Endpoint]
		_, sameNode := nodes[supplier.Node]
		_, sameCell := cells[supplier.Cell]
		if supplier.Revision <= 0 || supplier.Incarnation == "" || supplier.Node == "" || supplier.Cell == "" ||
			sameEndpoint || sameNode || sameCell {
			return nil, mesh.ErrObservationLimits
		}
		if !slices.Contains(r.endpoints, supplier.Endpoint) {
			// Keep this profile working with a single proxy ingress. Never
			// send a peer credential to a discovery-only address.
			return nil, errSupplierSnapshotUnsupported
		}
		endpoints[supplier.Endpoint] = struct{}{}
		nodes[supplier.Node] = struct{}{}
		cells[supplier.Cell] = struct{}{}
	}

	views, err := r.pullSupplierSnapshot(ctx, bounds, manifest)
	if err != nil {
		return nil, err
	}
	var current mesh.SupplierSnapshot
	if err := mesh.Call(ctx, r.guardClient, entry, mesh.SupplierSnapshotPath, r.internal, request, &current); err != nil {
		return nil, err
	}
	if current.ClusterID != manifest.ClusterID || current.TopologyVersion != manifest.TopologyVersion ||
		current.TopologyRevision != manifest.TopologyRevision || !slices.Equal(current.Suppliers, manifest.Suppliers) {
		return nil, &mesh.HTTPError{Status: http.StatusConflict, Code: "page_stale", Message: "observation suppliers changed"}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return views, nil
}

func (r *Runtime) pullSupplierSnapshot(ctx context.Context, bounds foundation.Bounds, manifest mesh.SupplierSnapshot) ([]entity.View, error) {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	type supplierResult struct {
		changes []mesh.ReplicaChange
		err     error
	}
	results := make([]chan supplierResult, len(manifest.Suppliers))
	parallel := min(supplierSnapshotParallelism, len(results))
	launch := func(i int) {
		result := make(chan supplierResult, 1)
		results[i] = result
		workers.Add(1)
		go func() {
			defer workers.Done()
			changes, err := r.readSupplier(ctx, bounds, manifest, manifest.Suppliers[i])
			result <- supplierResult{changes, err}
		}()
	}
	for i := range parallel {
		launch(i)
	}
	var views []entity.View
	var epochs []foundation.Epoch
	byID := make(map[foundation.EntityID]int)
	for i := range results {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-results[i]:
			if result.err != nil {
				return nil, result.err
			}
			if next := i + parallel; next < len(results) {
				launch(next)
			}
			for _, change := range result.changes {
				replica := change.Replica
				index, exists := byID[change.ID]
				if !exists {
					byID[change.ID] = len(views)
					views = append(views, replica.View)
					epochs = append(epochs, replica.Epoch)
				} else if replica.Epoch > epochs[index] || (replica.Epoch == epochs[index] && replica.View.Version > views[index].Version) {
					views[index], epochs[index] = replica.View, replica.Epoch
				}
			}
		}
	}
	slices.SortFunc(views, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return views, nil
}

func (r *Runtime) readSupplier(ctx context.Context, bounds foundation.Bounds, manifest mesh.SupplierSnapshot,
	supplier mesh.SnapshotSupplier,
) ([]mesh.ReplicaChange, error) {
	request := mesh.ReplicaPageRequest{
		ReplicaRequest: mesh.ReplicaRequest{Bounds: bounds, TopologyVersion: manifest.TopologyVersion},
		SupplierFence: &mesh.SupplierSnapshotFence{World: r.world, Space: r.space, ClusterID: manifest.ClusterID,
			TopologyRevision: manifest.TopologyRevision, MemberRevision: supplier.Revision},
	}
	page, err := mesh.ReadObservation[mesh.ReplicaChange](ctx, r.guardClient, supplier.Endpoint, mesh.ReplicaPagePath, r.internal, request)
	if err != nil {
		return nil, err
	}
	if page.TopologyVersion != manifest.TopologyVersion || page.Replica == nil || !page.Replica.Reset ||
		page.Replica.Base != 0 || page.Replica.Generation != supplier.Incarnation {
		return nil, mesh.ErrObservationLimits
	}
	var previous foundation.EntityID
	for _, change := range page.Items {
		if change.ID <= previous || change.Replica == nil || change.Replica.Owner != supplier.Cell ||
			change.Replica.View.ID != change.ID || !change.Replica.Valid() || !bounds.Contains(change.Replica.View.Position) {
			return nil, mesh.ErrObservationLimits
		}
		previous = change.ID
	}
	return page.Items, nil
}
