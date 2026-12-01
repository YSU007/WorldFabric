package meshnode

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestPendingJoinClaimHintReflectsServingOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 0)
	ingress, owner := fixture.nodes[0], fixture.nodes[1]
	for _, entry := range []struct {
		name    string
		gateway *Node
	}{
		{name: "local", gateway: owner},
		{name: "routed", gateway: ingress},
	} {
		t.Run(entry.name, func(t *testing.T) {
			request := mesh.PendingJoinCreateRequest{
				ID: entry.name, TTL: time.Minute, Spec: entity.Spec{Kind: "player", Position: foundation.Vec2{X: 1}},
			}
			var pending mesh.JoinGrant
			if err := mesh.Call(ctx, owner.http, owner.member.Endpoint, mesh.PendingJoinCreatePath, owner.config.Secret, request, &pending); err != nil {
				t.Fatal(err)
			}
			claim := mesh.PendingJoinClaimRequest{ID: request.ID, Entity: pending.Entity, Claimant: "gateway"}
			gateway := entry.gateway
			claimed, hint, err := mesh.ClaimPendingJoin(ctx, gateway.http, gateway.member.Endpoint, gateway.config.Secret, claim)
			if err != nil || claimed.State != mesh.JoinClaimed || claimed.Entity != pending.Entity || hint != owner.member.Endpoint {
				t.Fatalf("claim did not identify its serving owner: grant=%+v hint=%q error=%v", claimed, hint, err)
			}
			replayed, hint, err := mesh.ClaimPendingJoin(ctx, gateway.http, gateway.member.Endpoint, gateway.config.Secret, claim)
			if err != nil || replayed != claimed || hint != "" {
				t.Fatalf("claim replay changed its result or supplied a new route: grant=%+v hint=%q error=%v", replayed, hint, err)
			}
		})
	}
}
