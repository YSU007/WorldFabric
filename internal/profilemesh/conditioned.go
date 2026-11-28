package profilemesh

import (
	"context"
	"errors"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

var _ profile.ConditionedRuntime = (*Runtime)(nil)

func (r *Runtime) ObserveCommandSource(ctx context.Context, id foundation.EntityID) (entity.View, entity.ReadAnchor, error) {
	var result mesh.ConditionedSource
	err := r.callConditioned(ctx, mesh.ConditionedSourcePath, mesh.EntityRequest{ID: id}, &result)
	if err == nil && (result.View.ID != id || result.Anchor.Source != id || result.Anchor.MembershipRevision == 0) {
		err = ErrUnavailable
	}
	return result.View, result.Anchor, err
}

func (r *Runtime) ApplyConditioned(ctx context.Context, id string, command entity.ConditionedCommand) error {
	if err := command.Validate(); err != nil {
		return err
	}
	var result mesh.ConditionedSettlement
	err := r.callConditioned(ctx, mesh.ConditionedApplyPath, mesh.ConditionedRequest{ID: id, Condition: command}, &result)
	if err == nil && !result.Settled {
		return ErrUnavailable
	}
	return err
}

func (r *Runtime) callConditioned(ctx context.Context, path string, request, response any) error {
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		err := mesh.Call(ctx, r.guardClient, endpoint, path, r.internal, request, response)
		var status *mesh.HTTPError
		if errors.As(err, &status) && (status.MissingRoute() || status.Code == "persistent_mode_required") {
			// eachEndpoint can try a capable ingress without a downgrade.
			return &mesh.HTTPError{Status: http.StatusNotImplemented, Code: mesh.ConditionedUnsupportedCode,
				Message: "ingress does not serve conditioned settlement"}
		}
		return err
	})
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Code == mesh.ConditionedUnsupportedCode {
		return profile.ErrConditionedUnsupported
	}
	return err
}
