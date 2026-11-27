package mmo

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

func (g *Game) CreatePendingJoin(ctx context.Context, id string, request profile.JoinRequest, ttl time.Duration) (profile.JoinGrant, error) {
	runtime, ok := g.runtime.(profile.PendingJoinRuntime)
	if !ok {
		return profile.JoinGrant{}, profile.ErrJoinUnavailable
	}
	spec, err := g.spawnSpec(KindPlayer, request.Name, request.Position)
	if err != nil {
		return profile.JoinGrant{}, err
	}
	return runtime.CreatePendingJoin(ctx, id, spec, ttl)
}

func (g *Game) ClaimPendingJoin(ctx context.Context, id string, entityID foundation.EntityID, claimant string) (profile.JoinGrant, error) {
	runtime, ok := g.runtime.(profile.PendingJoinRuntime)
	if !ok {
		return profile.JoinGrant{}, profile.ErrJoinUnavailable
	}
	grant, err := runtime.ClaimPendingJoin(ctx, id, entityID, claimant)
	if err != nil {
		return profile.JoinGrant{}, err
	}
	if grant.Entity != entityID || grant.State != profile.JoinClaimed {
		return profile.JoinGrant{}, profile.ErrJoinUnavailable
	}
	g.mu.Lock()
	if g.players[entityID] == nil {
		g.players[entityID] = &player{strikes: make(map[string]strikeReceipt)}
	}
	g.mu.Unlock()
	return grant, nil
}

func (g *Game) LookupPendingJoin(ctx context.Context, id string) (profile.JoinGrant, bool, error) {
	runtime, ok := g.runtime.(profile.PendingJoinRuntime)
	if !ok {
		return profile.JoinGrant{}, false, profile.ErrJoinUnavailable
	}
	return runtime.LookupPendingJoin(ctx, id)
}
