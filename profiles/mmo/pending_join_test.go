package mmo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

type pendingJoinRuntime struct {
	profile.Runtime
	grant profile.JoinGrant
}

func (r *pendingJoinRuntime) CreatePendingJoin(ctx context.Context, _ string, spec entity.Spec, ttl time.Duration) (profile.JoinGrant, error) {
	id, err := r.Runtime.Spawn(ctx, spec)
	r.grant = profile.JoinGrant{Entity: id, State: profile.JoinPending, Deadline: time.Unix(2000, 0).Add(ttl)}
	return r.grant, err
}

func (r *pendingJoinRuntime) ClaimPendingJoin(_ context.Context, _ string, id foundation.EntityID, _ string) (profile.JoinGrant, error) {
	if id != r.grant.Entity {
		return profile.JoinGrant{}, profile.ErrConflict
	}
	r.grant.State = profile.JoinClaimed
	return r.grant, nil
}

func (r *pendingJoinRuntime) LookupPendingJoin(_ context.Context, _ string) (profile.JoinGrant, bool, error) {
	return r.grant, r.grant.Entity != 0, nil
}

func TestPendingJoinAdmitsPlayerOnlyAfterClaim(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	_, local := localWorld(t, cfg.TickInterval)
	runtime := &pendingJoinRuntime{Runtime: local}
	game := createGame(t, runtime, cfg)
	request := profile.JoinRequest{Name: "pending", Position: foundation.Vec2{X: -1}}
	grant, err := game.CreatePendingJoin(ctx, "join:fixture", request, time.Minute)
	if err != nil || grant.Entity == 0 || grant.State != profile.JoinPending {
		t.Fatalf("reserve: %+v %v", grant, err)
	}
	input := profile.InputRequest{ID: "first", Velocity: foundation.Vec2{X: 1}}
	if err := game.Input(ctx, grant.Entity, input); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("unclaimed entity accepted input: %v", err)
	}
	if claimed, err := game.ClaimPendingJoin(ctx, "join:fixture", grant.Entity, "gateway:one"); err != nil ||
		claimed.State != profile.JoinClaimed || claimed.Entity != grant.Entity {
		t.Fatalf("claim: %+v %v", claimed, err)
	}
	if err := game.Input(ctx, grant.Entity, input); err != nil {
		t.Fatalf("claimed player denied: %v", err)
	}
}
