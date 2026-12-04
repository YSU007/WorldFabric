package profilemesh

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

const supplierSnapshotParallelism = 4

var errSupplierSnapshotUnsupported = errors.New("supplier snapshot unavailable on the configured ingress")

type SupplierCapturePhase uint8

const (
	SupplierManifest SupplierCapturePhase = iota
	SupplierPull
	SupplierAssemble
	SupplierConfirm
	SupplierPhaseCount
)

type supplierCaptureTimingKey struct{}

// WithSupplierCaptureTiming collects sequential wall time for each actual
// stage of a full supplier capture. Retries can contribute more than once.
func WithSupplierCaptureTiming(ctx context.Context, record func(SupplierCapturePhase, time.Duration)) context.Context {
	return context.WithValue(ctx, supplierCaptureTimingKey{}, record)
}

func timeSupplierPhase(ctx context.Context, phase SupplierCapturePhase) func() {
	record, _ := ctx.Value(supplierCaptureTimingKey{}).(func(SupplierCapturePhase, time.Duration))
	if record == nil {
		return func() {}
	}
	start := time.Now()
	return func() { record(phase, time.Since(start)) }
}

func (r *Runtime) querySupplierSnapshot(ctx context.Context, entry string, bounds foundation.Bounds) ([]entity.View, error) {
	views, _, err := r.captureSupplierSnapshot(ctx, entry, bounds, false)
	return views, err
}

// QueryIndexedSnapshot keeps the supplier payload behind detached lookups.
// The indexed scope is the exact full world rectangle.
func (r *Runtime) QueryIndexedSnapshot(ctx context.Context, bounds foundation.Bounds) (*profile.IndexedSnapshot, error) {
	if r.supplierDelta == nil || !r.supplierSnapshot || bounds != r.worldBounds {
		return nil, profile.ErrIndexedSnapshotUnsupported
	}
	var snapshot *profile.IndexedSnapshot
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		var err error
		_, snapshot, err = r.captureSupplierSnapshot(ctx, endpoint, bounds, true)
		if err == nil {
			r.supplierReads.Add(1)
		}
		return err
	})
	if errors.Is(err, errSupplierSnapshotUnsupported) {
		return nil, profile.ErrIndexedSnapshotUnsupported
	}
	return snapshot, err
}

func (r *Runtime) captureSupplierSnapshot(ctx context.Context, entry string, bounds foundation.Bounds,
	indexed bool,
) ([]entity.View, *profile.IndexedSnapshot, error) {
	delta := r.supplierDelta
	completed := false
	if delta != nil {
		select {
		case delta.gate <- struct{}{}:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		defer func() {
			if !completed {
				delta.baseline = nil
			}
			<-delta.gate
		}()
	}
	request := mesh.SupplierSnapshotRequest{World: r.world, Space: r.space, Bounds: bounds}
	var manifest mesh.SupplierSnapshot
	endManifest := timeSupplierPhase(ctx, SupplierManifest)
	err := mesh.Call(ctx, r.guardClient, entry, mesh.SupplierSnapshotPath, r.internal, request, &manifest)
	endManifest()
	if mesh.ObservationUnsupported(err) {
		return nil, nil, errSupplierSnapshotUnsupported
	}
	if err != nil {
		return nil, nil, err
	}
	if manifest.ClusterID == 0 || manifest.TopologyVersion == 0 || manifest.TopologyRevision <= 0 ||
		len(manifest.Suppliers) == 0 || len(manifest.Suppliers) > mesh.MaxStickyAssignments {
		return nil, nil, mesh.ErrObservationLimits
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
			return nil, nil, mesh.ErrObservationLimits
		}
		if !slices.Contains(r.endpoints, supplier.Endpoint) {
			// Keep this profile working with a single proxy ingress. Never
			// send a peer credential to a discovery-only address.
			return nil, nil, errSupplierSnapshotUnsupported
		}
		endpoints[supplier.Endpoint] = struct{}{}
		nodes[supplier.Node] = struct{}{}
		cells[supplier.Cell] = struct{}{}
	}

	var views []entity.View
	var staged *supplierDeltaBaseline
	if delta == nil {
		views, err = r.pullSupplierSnapshot(ctx, bounds, manifest)
	} else {
		views, staged, err = r.pullSupplierDelta(ctx, bounds, manifest, indexed)
		if errors.Is(err, errSupplierRetentionLimit) {
			delta.baseline = nil
			views, err = r.pullSupplierSnapshot(ctx, bounds, manifest)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	var snapshot *profile.IndexedSnapshot
	if indexed {
		if staged != nil {
			snapshot = staged.indexed
		} else {
			endAssemble := timeSupplierPhase(ctx, SupplierAssemble)
			snapshot, err = profile.NewIndexedSnapshot(ctx, views)
			endAssemble()
			if err != nil {
				return nil, nil, err
			}
		}
	}
	var current mesh.SupplierSnapshot
	endConfirm := timeSupplierPhase(ctx, SupplierConfirm)
	err = mesh.Call(ctx, r.guardClient, entry, mesh.SupplierSnapshotPath, r.internal, request, &current)
	endConfirm()
	if err != nil {
		return nil, nil, err
	}
	if !sameSupplierManifest(current, manifest) {
		return nil, nil, &mesh.HTTPError{Status: http.StatusConflict, Code: "page_stale", Message: "observation suppliers changed"}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if delta != nil {
		delta.publish(staged)
	}
	completed = true
	return views, snapshot, nil
}

func sameSupplierManifest(a, b mesh.SupplierSnapshot) bool {
	return a.ClusterID == b.ClusterID && a.TopologyVersion == b.TopologyVersion &&
		a.TopologyRevision == b.TopologyRevision && slices.Equal(a.Suppliers, b.Suppliers)
}

func (r *Runtime) pullSupplierSnapshot(ctx context.Context, bounds foundation.Bounds, manifest mesh.SupplierSnapshot) ([]entity.View, error) {
	endPull := timeSupplierPhase(ctx, SupplierPull)
	runs, err := pullSupplierRuns(ctx, len(manifest.Suppliers), func(ctx context.Context, i int) ([]supplierRow, error) {
		frame, err := r.readSupplierFrame(ctx, bounds, manifest, manifest.Suppliers[i], nil)
		return packSupplierRows(frame.Changes), err
	}, nil)
	endPull()
	if err != nil {
		return nil, err
	}
	defer timeSupplierPhase(ctx, SupplierAssemble)()
	return mergeSupplierRows(ctx, runs)
}

func pullSupplierRuns[T any](ctx context.Context, count int, fetch func(context.Context, int) (T, error),
	accept func(T) error,
) ([]T, error) {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	type supplierResult struct {
		run T
		err error
	}
	results := make([]chan supplierResult, count)
	parallel := min(supplierSnapshotParallelism, len(results))
	launch := func(i int) {
		result := make(chan supplierResult, 1)
		results[i] = result
		workers.Add(1)
		go func() {
			defer workers.Done()
			run, err := fetch(ctx, i)
			result <- supplierResult{run, err}
		}()
	}
	for i := range parallel {
		launch(i)
	}
	runs := make([]T, count)
	for i := range results {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-results[i]:
			if result.err != nil {
				return nil, result.err
			}
			if accept != nil {
				if err := accept(result.run); err != nil {
					return nil, err
				}
			}
			if next := i + parallel; next < len(results) {
				launch(next)
			}
			runs[i] = result.run
		}
	}
	return runs, nil
}

func (r *Runtime) readSupplierFrame(ctx context.Context, bounds foundation.Bounds, manifest mesh.SupplierSnapshot,
	supplier mesh.SnapshotSupplier, prior *supplierCachedRun,
) (mesh.ReplicaFrame, error) {
	request := mesh.ReplicaPageRequest{
		ReplicaRequest: mesh.ReplicaRequest{Bounds: bounds, TopologyVersion: manifest.TopologyVersion},
		SupplierFence: &mesh.SupplierSnapshotFence{World: r.world, Space: r.space, ClusterID: manifest.ClusterID,
			TopologyRevision: manifest.TopologyRevision, MemberRevision: supplier.Revision},
	}
	if prior != nil {
		request.Generation, request.After = supplier.Incarnation, prior.sequence
	}
	page, err := mesh.ReadObservation[mesh.ReplicaChange](ctx, r.guardClient, supplier.Endpoint, mesh.ReplicaPagePath, r.internal, request)
	if err != nil {
		return mesh.ReplicaFrame{}, err
	}
	version := page.Replica
	if page.TopologyVersion != manifest.TopologyVersion || version == nil || version.Generation != supplier.Incarnation ||
		(version.Reset && version.Base != 0) || (!version.Reset && prior == nil) {
		return mesh.ReplicaFrame{}, mesh.ErrObservationLimits
	}
	var previous foundation.EntityID
	for _, change := range page.Items {
		if change.ID <= previous || (change.Replica == nil && version.Reset) ||
			(change.Replica != nil && (change.Replica.Owner != supplier.Cell || change.Replica.View.ID != change.ID ||
				!change.Replica.Valid() || !bounds.Contains(change.Replica.View.Position))) {
			return mesh.ReplicaFrame{}, mesh.ErrObservationLimits
		}
		previous = change.ID
	}
	return mesh.ReplicaFrame{Generation: version.Generation, Base: version.Base, Sequence: version.Sequence, Reset: version.Reset, Changes: page.Items}, nil
}
