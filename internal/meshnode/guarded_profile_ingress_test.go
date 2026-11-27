package meshnode

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
)

func TestGuardedMMOVelocityRemainsAtomicWithOneConfiguredIngress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	game, player, fixture := durableMMOInputFixtureMode(t, ctx, kv, velocityInputMode{guarded: true})
	owner := fixture.nodes[1]
	before := readTickMover(t, owner, player)
	if !owner.owns(before) {
		t.Fatalf("fixture does not have an unlisted owner: %+v", before.Authority)
	}
	start := fixture.peerRequests.Load()
	input := profile.InputRequest{ID: "relay-mmo-velocity", Velocity: foundation.Vec2{X: 4}}
	kv.loseAck.Store(true)
	if err := game.Input(ctx, player, input); !errors.Is(err, profilemesh.ErrUnavailable) {
		t.Fatalf("relay with unknown outcome returned %v", err)
	}
	if count := fixture.peerRequests.Load() - start; count != 3 || fixture.routedCommands.Load() != 0 {
		t.Fatalf("late outcome triggered extra routing or an unguarded command: requests=%d", count)
	}
	kv.assertCalls(t, 0, 1, 1)
	committed := readTickMover(t, owner, player)
	if committed.State.Version != before.State.Version+1 || committed.State.Velocity != input.Velocity {
		t.Fatalf("lost response is not backed by a single motion input: %+v", committed.State)
	}
	if err := game.Input(ctx, player, input); err != nil {
		t.Fatalf("same command ID could not reconcile through configured ingress: %v", err)
	}
	kv.assertCalls(t, 0, 1, 0)
	if replay := readTickMover(t, owner, player); replay.Revision != committed.Revision {
		t.Fatalf("relay replay rewrote canonical revision %d as %d", committed.Revision, replay.Revision)
	}
}
