package profilemesh

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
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
	request := mesh.ObservedQuery{ObserverOperation: r.observerOperation(observer), Bounds: region.Bounds()}
	var results []entity.View
	var ingress string
	oldIngress := observer.Route
	first := max(0, slices.Index(r.endpoints, oldIngress))
	err := r.eachEndpoint(ctx, first, func(endpoint string) error {
		var views []entity.View
		err := mesh.Call(ctx, r.guardClient, endpoint, mesh.ObservedQueryPath, r.internal, request, &views)
		if err != nil {
			var status *mesh.HTTPError
			if mesh.ResponseLimited(err) || errors.As(err, &status) &&
				(status.MissingRoute() || status.Status == http.StatusTooManyRequests && status.Code == mesh.ObserverLimitCode) {
				return nil
			}
			return err
		}
		results, ingress = views, endpoint
		return nil
	})
	if err != nil {
		return nil, err
	}
	if ingress == "" {
		results, err = r.Query(ctx, region)
		if err != nil {
			return nil, err
		}
	} else {
		results = slices.DeleteFunc(results, func(view entity.View) bool { return !region.Contains(view.Position) })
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
