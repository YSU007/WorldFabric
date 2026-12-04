package worker

import (
	"context"
	"errors"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshnode"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (b *Backend) AuthorityOffloadEnabled() bool { return b.node.SupportsAuthorityOffload() }

func (b *Backend) AuthorityOffload(ctx context.Context, target v1.ControlScope, request v1.AuthorityOffloadRequest) (v1.AuthorityOffloadReceipt, error) {
	if !b.AuthorityOffloadEnabled() {
		return v1.AuthorityOffloadReceipt{}, v1.ErrUnsupported
	}
	if err := request.Validate(); err != nil {
		return v1.AuthorityOffloadReceipt{}, err
	}
	if target.WorldID != b.id.World || target.SpaceID != b.id.Space || target.InstanceID != b.id.Incarnation {
		return v1.AuthorityOffloadReceipt{}, v1.ErrForbidden
	}
	result, err := b.node.OffloadAuthority(ctx, mesh.AuthorityOffloadRequest{
		MigrationID: request.MigrationID, Entity: request.EntityID, SourceEpoch: request.SourceEpoch,
		TargetNode: request.TargetWorker, TargetCell: request.TargetCell,
	})
	if err != nil {
		return v1.AuthorityOffloadReceipt{}, offloadError(err)
	}
	var outcome string
	switch result.Stage {
	case mesh.OffloadCommitted:
		outcome = "committed"
	case mesh.OffloadAborted:
		outcome = "aborted"
	default:
		return v1.AuthorityOffloadReceipt{}, v1.ErrUnavailable
	}
	return v1.AuthorityOffloadReceipt{
		ControlScope: target, AuthorityOffloadTarget: request.AuthorityOffloadTarget,
		MigrationID: result.MigrationID, RuntimeMigrationID: authority.OffloadMigrationID(result.MigrationID), Outcome: outcome,
		SourceWorker: result.Source.Node, SourceCell: result.SourceCell, TargetEpoch: result.TargetEpoch,
		GeometryVersion: result.GeometryVersion, Revision: result.Revision,
	}, nil
}

func offloadError(err error) error {
	var peer *mesh.HTTPError
	switch {
	case errors.Is(err, entity.ErrInvalid):
		return v1.ErrBadQuery
	case errors.Is(err, meshnode.ErrStaleAuthority), errors.Is(err, authority.ErrConflict),
		errors.Is(err, authority.ErrFrozen), errors.Is(err, authority.ErrFenced):
		return v1.ErrConflict
	case errors.Is(err, authority.ErrNotFound):
		return v1.ErrNotFound
	case errors.Is(err, authority.ErrStickyOffloadRequired), errors.Is(err, meshnode.ErrPersistentMode):
		return v1.ErrUnsupported
	case errors.As(err, &peer):
		switch peer.Status {
		case http.StatusBadRequest:
			return v1.ErrBadQuery
		case http.StatusNotFound:
			return v1.ErrNotFound
		case http.StatusConflict:
			return v1.ErrConflict
		case http.StatusNotImplemented:
			return v1.ErrUnsupported
		}
	}
	return inspectError(err)
}
