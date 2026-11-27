// Package profilemesh connects a game profile to a durable mesh.
package profilemesh

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/protocol/mesh"
)

var ErrUnavailable = errors.New("profile mesh unavailable")

type Runtime struct {
	endpoints []string
	internal  string
	clientKey string
	client    *http.Client
}

func New(config mesh.Config, endpoints []string, client *http.Client) (*Runtime, error) {
	if config.Secret == "" || config.ClientToken == "" || len(endpoints) == 0 {
		return nil, world.ErrConfig
	}
	for _, endpoint := range endpoints {
		if !mesh.ValidEndpoint(endpoint) {
			return nil, world.ErrConfig
		}
	}
	if client == nil {
		client = mesh.NewHTTPClient()
	}
	return &Runtime{endpoints: slices.Clone(endpoints), internal: config.Secret, clientKey: config.ClientToken, client: client}, nil
}

func (r *Runtime) Spawn(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	var discovered mesh.Discovery
	if err := r.call(ctx, "/internal/v3/discover", r.internal, mesh.Empty{}, &discovered); err != nil {
		return 0, err
	}
	layout, err := discovered.Topology.Layout()
	if err != nil {
		return 0, err
	}
	cell, found := layout.Locate(spec.Position)
	if !found {
		return 0, world.ErrOutOfWorld
	}
	var target foundation.NodeID
	for _, assignment := range discovered.Topology.Assignments {
		if assignment.Cell == cell {
			target = assignment.Node
			break
		}
	}
	for _, member := range discovered.Members {
		if member.Node == target && member.Cell == cell {
			var authority mesh.Authority
			err := mesh.Call(ctx, r.client, member.Endpoint, "/v1/spawn", r.clientKey, spec, &authority)
			// Spawn has no external CommandID. Do not retry an unknown result.
			return authority.Entity, mapError(err)
		}
	}
	return 0, ErrUnavailable
}

func (r *Runtime) Apply(ctx context.Context, id string, command entity.Command) error {
	return r.call(ctx, "/v2/command", r.clientKey, mesh.CommandRequest{ID: id, Command: command}, nil)
}

func (r *Runtime) View(ctx context.Context, id foundation.EntityID) (entity.View, error) {
	var view entity.View
	err := r.call(ctx, "/internal/v3/entity", r.internal, mesh.EntityRequest{ID: id}, &view)
	return view, err
}

func (r *Runtime) SystemView(ctx context.Context, id foundation.EntityID) (entity.View, foundation.Version, error) {
	var reply mesh.SystemView
	err := r.call(ctx, "/internal/v3/system/view", r.internal, mesh.EntityRequest{ID: id}, &reply)
	return reply.View, reply.Version, err
}

func (r *Runtime) ApplySystem(ctx context.Context, command entity.Command) error {
	return r.call(ctx, "/internal/v3/system/apply", r.internal, command, nil)
}

func (r *Runtime) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	var views []entity.View
	bounds := region.Bounds()
	err := r.eachEndpoint(ctx, func(endpoint string) error {
		var complete []entity.View
		err := mesh.Call(ctx, r.client, endpoint, "/v1/query", r.clientKey, bounds, &complete)
		if mesh.ResponseLimited(err) {
			page, pageErr := mesh.ReadObservation[entity.View](ctx, r.client, endpoint, mesh.QueryPagePath, r.clientKey,
				mesh.QueryPageRequest{Bounds: bounds})
			if mesh.ObservationUnsupported(pageErr) {
				return err
			}
			if pageErr != nil {
				return pageErr
			}
			if page.Replica != nil {
				return mesh.ErrObservationLimits
			}
			complete, err = page.Items, nil
		}
		if err == nil {
			views = complete
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(views, func(view entity.View) bool { return !region.Contains(view.Position) }), nil
}

func (r *Runtime) Schedule(ctx context.Context, id string, at time.Time, command entity.Command) error {
	return r.call(ctx, "/v2/timer", r.clientKey, mesh.TimerRequest{ID: id, At: at, Command: command}, nil)
}

func (r *Runtime) SubmitPlan(ctx context.Context, plan simulation.Plan) error {
	return r.call(ctx, "/v3/plan", r.clientKey, plan, nil)
}

// Advance leaves pacing to the connected worldd workers.
func (r *Runtime) Advance(ctx context.Context) error { return ctx.Err() }

func (r *Runtime) call(ctx context.Context, path, token string, request, response any) error {
	return r.eachEndpoint(ctx, func(endpoint string) error {
		return mesh.Call(ctx, r.client, endpoint, path, token, request, response)
	})
}

func (r *Runtime) eachEndpoint(ctx context.Context, invoke func(string) error) error {
	var failure error
	for _, delay := range [...]time.Duration{0, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond} {
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		retry := false
		for _, endpoint := range r.endpoints {
			err := invoke(endpoint)
			if err == nil {
				return nil
			}
			var status *mesh.HTTPError
			if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
				if status.Code != "stale_authority" && status.Code != "authority_migrating" && status.Code != "page_stale" {
					return mapError(err)
				}
				retry = true
			}
			failure = err
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		if !retry {
			break
		}
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, failure)
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	var status *mesh.HTTPError
	if !errors.As(err, &status) {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	switch {
	case status.Status == http.StatusNotFound:
		return entity.ErrNotFound
	case status.Code == "version_conflict":
		return entity.ErrVersionConflict
	case status.Status == http.StatusConflict:
		return profile.ErrConflict
	case status.Status == http.StatusBadRequest:
		return profile.ErrInput
	case status.Status == http.StatusTooManyRequests:
		return profile.ErrCapacity
	case status.Status >= http.StatusInternalServerError:
		return fmt.Errorf("%w: %w", ErrUnavailable, status)
	default:
		return status
	}
}
