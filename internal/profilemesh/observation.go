package profilemesh

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

const (
	observerRequestLife = 8 * time.Second
	observerReleaseTime = 150 * time.Millisecond
)

func (r *Runtime) QueryObserved(ctx context.Context, observer *profile.Observer, region interest.Region) ([]entity.View, error) {
	if observer == nil {
		return nil, profile.ErrInput
	}
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	if candidates, ok := regionCandidateRequest(region); ok {
		candidates, err := r.queryObservedCandidates(ctx, observer, candidates)
		if !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
			return filterRegion(candidates, region), err
		}
	}
	request := mesh.ObservedQuery{ObserverOperation: r.observerOperation(observer), Bounds: region.Bounds()}
	results, err := r.queryObserved(ctx, observer, mesh.ObservedQueryPath, request, false, func(ctx context.Context) ([]entity.View, error) {
		return r.Query(ctx, region)
	})
	if err != nil {
		return nil, err
	}
	return filterRegion(results, region), nil
}

func (r *Runtime) QueryObservedCandidates(ctx context.Context, observer *profile.Observer, regions []foundation.Bounds, globalKind string) ([]entity.View, error) {
	request, err := regionCandidates(regions, globalKind)
	if err != nil {
		return nil, err
	}
	return r.queryObservedCandidates(ctx, observer, request)
}

func (r *Runtime) QueryObservedChunkCandidates(ctx context.Context, observer *profile.Observer, bounds foundation.Bounds,
	coverage *interest.ChunkCoverage, globalKind string,
) ([]entity.View, error) {
	request := mesh.CandidatePageRequest{Bounds: bounds, ChunkCoverage: coverage, GlobalKind: globalKind}
	if coverage == nil || !request.Selection().ValidSelection() {
		return nil, interest.ErrRegion
	}
	return r.queryObservedCandidates(ctx, observer, request)
}

func (r *Runtime) queryObservedCandidates(ctx context.Context, observer *profile.Observer, candidates mesh.CandidatePageRequest) ([]entity.View, error) {
	if observer == nil {
		return nil, profile.ErrInput
	}
	request := mesh.ObservedCandidateQuery{ObserverOperation: r.observerOperation(observer), Bounds: candidates.Bounds,
		Regions: candidates.Regions, ChunkCoverage: candidates.ChunkCoverage, GlobalKind: candidates.GlobalKind}
	// An entity of GlobalKind may project into the selection while its stored
	// position is elsewhere. Return the conservative candidate set untouched.
	return r.queryObserved(ctx, observer, mesh.ObservedCandidateQueryPath, request, candidates.ChunkCoverage != nil,
		func(ctx context.Context) ([]entity.View, error) { return r.queryCandidates(ctx, candidates) })
}

func (r *Runtime) queryObserved(ctx context.Context, observer *profile.Observer, path string, request any, usesChunkCoverage bool,
	fallback func(context.Context) ([]entity.View, error),
) ([]entity.View, error) {
	var results []entity.View
	var ingress string
	observer.LastRead = profile.ObserverReadDiagnostics{}
	oldIngress := observer.Route
	first := max(0, slices.Index(r.endpoints, oldIngress))
	err := r.eachEndpoint(ctx, first, func(endpoint string) error {
		var views []entity.View
		var diagnostics mesh.ObservationReadDiagnostics
		var err error
		if observer.MeasureReads {
			diagnostics, err = mesh.CallObservedWithDiagnostics(ctx, r.guardClient, endpoint, path, r.internal, request, &views)
		} else {
			err = mesh.Call(ctx, r.guardClient, endpoint, path, r.internal, request, &views)
		}
		if err != nil {
			var status *mesh.HTTPError
			if mesh.ResponseLimited(err) || errors.As(err, &status) &&
				(status.MissingRoute() || status.Code == mesh.CandidateUnsupported ||
					usesChunkCoverage && status.Status == http.StatusBadRequest && status.Code == "invalid_request" ||
					status.Status == http.StatusTooManyRequests && status.Code == mesh.ObserverLimitCode) {
				return nil
			}
			return err
		}
		results, ingress = views, endpoint
		for _, id := range diagnostics.BoundaryMembers {
			if _, found := slices.BinarySearchFunc(views, id, func(view entity.View, id foundation.EntityID) int {
				return cmp.Compare(view.ID, id)
			}); !found {
				diagnostics.BoundaryMembers = nil
				break
			}
		}
		observer.LastRead = profile.ObserverReadDiagnostics(diagnostics)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if ingress == "" {
		results, err = fallback(ctx)
		if err != nil {
			return nil, err
		}
	}
	observer.Route = ingress
	if oldIngress != "" && oldIngress != ingress {
		r.releaseAt(ctx, oldIngress, r.observerOperation(observer))
	}
	return results, nil
}

func (r *Runtime) ReleaseObservation(ctx context.Context, observer *profile.Observer) {
	if observer == nil {
		return
	}
	if endpoint := observer.Route; endpoint != "" {
		observer.Route = ""
		r.releaseAt(ctx, endpoint, r.observerOperation(observer))
	}
}

func (r *Runtime) releaseAt(ctx context.Context, endpoint string, op mesh.ObserverOperation) {
	if !slices.Contains(r.endpoints, endpoint) {
		return
	}
	release, cancel := context.WithTimeout(context.WithoutCancel(ctx), observerReleaseTime)
	defer cancel()
	_ = mesh.Call(release, r.guardClient, endpoint, mesh.ReleaseObserverPath, r.internal, op, nil)
}

func (r *Runtime) observerOperation(observer *profile.Observer) mesh.ObserverOperation {
	return mesh.ObserverOperation{
		World: r.world, Space: r.space, ID: observer.ID, Serial: observer.Serial,
		ValidUntilUnixMS: time.Now().Add(observerRequestLife).UnixMilli(),
	}
}
