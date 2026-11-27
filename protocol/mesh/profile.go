package mesh

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

const (
	ProfileEntityPath          = "/internal/v3/entity"
	OwnerEndpointHintHeader    = "X-DWE-Owner-Endpoint"
	GuardedVelocityPath        = "/internal/v3/profile/guarded-velocity"
	RoutedGuardedVelocityPath  = "/internal/v3/profile/guarded-velocity-routed"
	GuardedVelocityNotOwner    = "guarded_velocity_not_owner"
	GuardedVelocityUnsupported = "guarded_velocity_unsupported"
	InvalidPublicUintCode      = "invalid_public_uint"
	ZeroPublicUintCode         = "zero_public_uint"
)

type Discovery struct {
	Topology Topology `json:"topology"`
	Members  []Member `json:"members"`
}

type EntityRequest struct {
	ID foundation.EntityID `json:"id"`
}

type GuardedVelocityRequest struct {
	CommandRequest
	Condition entity.PublicUintCondition `json:"condition"`
}

// ReadEntityView returns the v3 entity view with its optional transport hint.
func ReadEntityView(ctx context.Context, client *http.Client, endpoint, secret string, id foundation.EntityID) (entity.View, string, error) {
	var view entity.View
	var ownerHint string
	_, err := callWithResponseHeader(ctx, client, endpoint, ProfileEntityPath, secret, EntityRequest{ID: id}, &view,
		OwnerEndpointHintHeader, &ownerHint)
	return view, ownerHint, err
}

type SystemView struct {
	View    entity.View        `json:"view"`
	Version foundation.Version `json:"version"`
}

type RoutedSystemCommand struct {
	Authority Authority      `json:"authority"`
	Fencing   string         `json:"fencing"`
	Command   entity.Command `json:"command"`
}
