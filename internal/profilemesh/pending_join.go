package profilemesh

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

var _ profile.PendingJoinRuntime = (*Runtime)(nil)
var _ profile.PlayerSpawnRuntime = (*Runtime)(nil)

// CreatePendingJoin reserves the durable actor. Recovering an uncertain
// create checks the original spec before accepting an existing receipt.
func (r *Runtime) CreatePendingJoin(ctx context.Context, id string, spec entity.Spec, ttl time.Duration) (profile.JoinGrant, error) {
	request := mesh.PendingJoinCreateRequest{ID: id, Spec: spec, TTL: ttl}
	if err := request.Validate(); err != nil {
		return profile.JoinGrant{}, err
	}
	lookup := mesh.PendingJoinLookupRequest{ID: id, Spec: &spec}
	if prior, found, err := r.lookupPendingJoin(ctx, lookup); err != nil || found {
		return prior, err
	}
	member, err := r.spawnMember(ctx, spec.Position)
	if err != nil {
		return profile.JoinGrant{}, err
	}

	var grant mesh.JoinGrant
	err = mesh.Call(ctx, r.client, member.Endpoint, mesh.PendingJoinCreatePath, r.internal, request, &grant)
	if err == nil {
		if grant.Valid() {
			return profileJoinGrant(grant), nil
		}
		err = errors.New("invalid pending join response")
	}
	createErr := mapError(err)
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
		switch status.Code {
		case "stale_authority", "authority_migrating":
			createErr = fmt.Errorf("%w: %w", ErrUnavailable, status)
		default:
			return profile.JoinGrant{}, createErr
		}
	}
	if ctx.Err() == nil {
		prior, found, lookupErr := r.lookupPendingJoin(ctx, lookup)
		if lookupErr != nil {
			return profile.JoinGrant{}, errors.Join(createErr, lookupErr)
		}
		if found {
			return prior, nil
		}
	}
	return profile.JoinGrant{}, createErr
}

// LookupPendingJoin reads the durable lifecycle from a configured live ingress.
// It does not admit a player or establish which claimant owns the grant.
func (r *Runtime) LookupPendingJoin(ctx context.Context, id string) (profile.JoinGrant, bool, error) {
	return r.lookupPendingJoin(ctx, mesh.PendingJoinLookupRequest{ID: id})
}

func (r *Runtime) lookupPendingJoin(ctx context.Context, request mesh.PendingJoinLookupRequest) (profile.JoinGrant, bool, error) {
	if err := request.Validate(); err != nil {
		return profile.JoinGrant{}, false, err
	}
	var result mesh.PendingJoinLookupResult
	if err := r.call(ctx, mesh.PendingJoinLookupPath, r.internal, request, &result); err != nil {
		return profile.JoinGrant{}, false, err
	}
	if result.Found && result.Grant.Valid() {
		return profileJoinGrant(result.Grant), true, nil
	}
	if !result.Found && result.Grant.Entity == 0 && result.Grant.State == "" && result.Grant.Deadline.IsZero() {
		return profile.JoinGrant{}, false, nil
	}
	return profile.JoinGrant{}, false, fmt.Errorf("%w: invalid pending join lookup response", ErrUnavailable)
}

// ClaimPendingJoin asks the current authority to claim the actor for this
// gateway incarnation. After a lost response, retain the same claimant ID.
func (r *Runtime) ClaimPendingJoin(ctx context.Context, id string, entityID foundation.EntityID, claimant string) (profile.JoinGrant, error) {
	request := mesh.PendingJoinClaimRequest{ID: id, Entity: entityID, Claimant: claimant}
	if err := request.Validate(); err != nil {
		return profile.JoinGrant{}, err
	}
	var grant mesh.JoinGrant
	var hint string
	if err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		var err error
		grant, hint, err = mesh.ClaimPendingJoin(ctx, r.client, endpoint, r.internal, request)
		return err
	}); err != nil {
		return profile.JoinGrant{}, err
	}
	if !grant.Valid() || grant.Entity != entityID || grant.State != mesh.JoinClaimed {
		return profile.JoinGrant{}, fmt.Errorf("%w: invalid pending join claim response", ErrUnavailable)
	}
	r.rememberAdmittedOwner(entityID, hint)
	return profileJoinGrant(grant), nil
}

func profileJoinGrant(grant mesh.JoinGrant) profile.JoinGrant {
	return profile.JoinGrant{Entity: grant.Entity, Deadline: grant.Deadline, State: profile.JoinGrantState(grant.State)}
}
