package meshnode

import (
	"context"
	"net/http"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) pendingJoinHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.PendingJoinCreatePath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.PendingJoinCreateRequest
		if readRequest(w, r, n.config.Secret, &request) {
			result, err := n.createPendingJoin(r.Context(), request)
			writeResult(w, result, err)
		}
	})
	mux.HandleFunc("POST "+mesh.PendingJoinLookupPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.PendingJoinLookupRequest
		if readRequest(w, r, n.config.Secret, &request) {
			result, err := n.lookupPendingJoin(r.Context(), request)
			writeResult(w, result, err)
		}
	})
	mux.HandleFunc("POST "+mesh.PendingJoinClaimPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.PendingJoinClaimRequest
		if readRequest(w, r, n.config.Secret, &request) {
			result, hint, err := n.routePendingJoinClaim(r.Context(), request)
			writeJoinClaimResult(w, result, hint, err)
		}
	})
	mux.HandleFunc("POST "+mesh.PendingJoinRoutedClaimPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedPendingJoinClaim
		if readRequest(w, r, n.config.Secret, &request) {
			result, hint, err := n.claimPendingJoinLocal(r.Context(), request)
			writeJoinClaimResult(w, result, hint, err)
		}
	})
}

func writeJoinClaimResult(w http.ResponseWriter, grant mesh.JoinGrant, hint string, err error) {
	if err == nil && hint != "" && grant.Valid() && grant.State == mesh.JoinClaimed {
		w.Header().Set(mesh.OwnerEndpointHintHeader, hint)
	}
	writeResult(w, grant, err)
}

func pendingJoinKey(id string) authority.SpawnKey {
	return authority.SpawnKey{Scope: mesh.PendingJoinScope, ID: id}
}

func joinGrantResponse(grant authority.JoinGrant) mesh.JoinGrant {
	return mesh.JoinGrant{Entity: grant.Entity, Deadline: grant.Deadline, State: mesh.JoinGrantState(grant.State)}
}

func (n *Node) lookupPendingJoin(ctx context.Context, request mesh.PendingJoinLookupRequest) (mesh.PendingJoinLookupResult, error) {
	if n.store == nil {
		return mesh.PendingJoinLookupResult{}, ErrPersistentMode
	}
	if err := request.Validate(); err != nil {
		return mesh.PendingJoinLookupResult{}, err
	}
	key := pendingJoinKey(request.ID)
	if request.Spec != nil {
		grant, found, err := n.store.LookupPendingJoin(ctx, key, *request.Spec)
		return mesh.PendingJoinLookupResult{Found: found, Grant: joinGrantResponse(grant)}, err
	}
	grant, found, err := n.store.LookupJoinGrant(ctx, key)
	return mesh.PendingJoinLookupResult{Found: found, Grant: joinGrantResponse(grant)}, err
}

func (n *Node) createPendingJoin(ctx context.Context, request mesh.PendingJoinCreateRequest) (mesh.JoinGrant, error) {
	if err := request.Validate(); err != nil {
		return mesh.JoinGrant{}, err
	}
	prior, err := n.lookupPendingJoin(ctx, mesh.PendingJoinLookupRequest{ID: request.ID, Spec: &request.Spec})
	if err != nil || prior.Found {
		return prior.Grant, err
	}
	if err := n.requireSpawnAssignment(ctx, request.Spec.Position); err != nil {
		return mesh.JoinGrant{}, err
	}
	grant, replayed, err := n.store.CreatePendingJoin(ctx, n.identity(), pendingJoinKey(request.ID), request.Spec, time.Now().UTC(), request.TTL)
	if err != nil {
		return mesh.JoinGrant{}, err
	}
	if !replayed {
		record, err := n.store.Get(ctx, grant.Entity)
		if err != nil {
			return mesh.JoinGrant{}, err
		}
		if err := n.install(record); err != nil {
			return mesh.JoinGrant{}, err
		}
	}
	return joinGrantResponse(grant), nil
}

func (n *Node) routePendingJoinClaim(ctx context.Context, request mesh.PendingJoinClaimRequest) (mesh.JoinGrant, string, error) {
	if n.store == nil {
		return mesh.JoinGrant{}, "", ErrPersistentMode
	}
	if err := request.Validate(); err != nil {
		return mesh.JoinGrant{}, "", err
	}
	key := pendingJoinKey(request.ID)
	prior, found, err := n.store.LookupJoinGrant(ctx, key)
	if err != nil {
		return mesh.JoinGrant{}, "", err
	}
	if !found {
		return mesh.JoinGrant{}, "", authority.ErrNotFound
	}
	if prior.Entity != request.Entity {
		return mesh.JoinGrant{}, "", authority.ErrOperationConflict
	}
	if prior.State != authority.JoinPending {
		// A confirmed grant can be replayed on a live ingress while the owner
		// is down. Storage still has to authenticate the same claimant.
		expected := authority.Record{Authority: mesh.Authority{Entity: request.Entity}}
		grant, err := n.store.ClaimJoin(ctx, n.identity(), key, request.Claimant, expected, time.Now().UTC())
		return joinGrantResponse(grant), "", err
	}
	current, err := n.store.GetActive(ctx, request.Entity)
	if err != nil {
		return mesh.JoinGrant{}, "", err
	}
	routed := mesh.RoutedPendingJoinClaim{Claim: request, Authority: current.Authority, Fencing: current.Fencing}
	if n.owns(current) {
		return n.claimPendingJoinLocal(ctx, routed)
	}
	n.load.noteCross(current.Authority.Cell)
	result, hint, err := mesh.ClaimPendingJoinAtOwner(ctx, n.http, current.Authority.Endpoint, n.config.Secret, routed)
	if err != nil {
		return mesh.JoinGrant{}, "", peerCommandError(err)
	}
	if result.Entity != request.Entity || hint != current.Authority.Endpoint {
		hint = ""
	}
	return result, hint, nil
}

func (n *Node) claimPendingJoinLocal(ctx context.Context, request mesh.RoutedPendingJoinClaim) (mesh.JoinGrant, string, error) {
	if n.store == nil {
		return mesh.JoinGrant{}, "", ErrPersistentMode
	}
	if err := request.Claim.Validate(); err != nil {
		return mesh.JoinGrant{}, "", err
	}
	id := request.Claim.Entity
	if request.Authority.Entity != id {
		return mesh.JoinGrant{}, "", entity.ErrInvalid
	}
	if !n.routedAuthority(request.Authority, request.Fencing) {
		return mesh.JoinGrant{}, "", ErrStaleAuthority
	}
	unlock := n.lockAuthorityWrite(id, true)
	defer unlock()
	current, err := n.store.GetActive(ctx, id)
	if err != nil {
		return mesh.JoinGrant{}, "", err
	}
	if !n.owns(current) || current.Authority.Epoch != request.Authority.Epoch || current.Fencing != request.Fencing {
		return mesh.JoinGrant{}, "", ErrStaleAuthority
	}
	grant, err := n.store.ClaimJoin(ctx, n.identity(), pendingJoinKey(request.Claim.ID), request.Claim.Claimant, current, time.Now().UTC())
	return joinGrantResponse(grant), current.Authority.Endpoint, err
}
