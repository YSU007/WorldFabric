package meshnode

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestProfileViewThroughNonOwnerPreservesPublicProjection(t *testing.T) {
	ctx := context.Background()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 0)
	owner, peer := fixture.nodes[0], fixture.nodes[1]
	row, err := owner.store.Create(ctx, owner.identity(), entity.Spec{Kind: "troop", Position: foundation.Vec2{X: -1, Y: 1},
		Components: map[string]entity.Component{
			"owner":  {Public: true, Data: []byte("alliance")},
			"secret": {Data: []byte("owner-only value")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if row.Authority.Entity%2 != 1 {
		t.Fatalf("fixture ID %d does not select the nonowner", row.Authority.Entity)
	}
	endpoints := []string{owner.member.Endpoint, peer.member.Endpoint}
	runtime, err := profilemesh.New(mesh.Config{Secret: owner.config.Secret, ClientToken: "profile"}, endpoints, owner.http)
	if err != nil {
		t.Fatal(err)
	}
	view, err := runtime.View(ctx, row.Authority.Entity)
	if err != nil || view.ID != row.Authority.Entity || view.Version != row.State.ViewVersion ||
		string(view.Components["owner"]) != "alliance" || len(view.Components) != 1 {
		t.Fatalf("nonowner profile projection=%+v err=%v", view, err)
	}
	if fixture.peerRequests.Load() != 1 {
		t.Fatalf("cold read should have reached only the nonowner: %d requests", fixture.peerRequests.Load())
	}

	untrusted, err := profilemesh.New(mesh.Config{Secret: "wrong-token", ClientToken: "profile"}, endpoints, owner.http)
	if err != nil {
		t.Fatal(err)
	}
	_, err = untrusted.View(ctx, row.Authority.Entity)
	var status *mesh.HTTPError
	if !errors.As(err, &status) || status.Status != http.StatusUnauthorized || fixture.peerRequests.Load() != 2 {
		t.Fatalf("nonowner bypassed token checks or retried after authorization failure: calls=%d err=%v",
			fixture.peerRequests.Load(), err)
	}
}
