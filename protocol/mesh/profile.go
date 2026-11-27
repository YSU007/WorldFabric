package mesh

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

const (
	ProfileEntityPath       = "/internal/v3/entity"
	OwnerEndpointHintHeader = "X-DWE-Owner-Endpoint"
)

type Discovery struct {
	Topology Topology `json:"topology"`
	Members  []Member `json:"members"`
}

type EntityRequest struct {
	ID foundation.EntityID `json:"id"`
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
