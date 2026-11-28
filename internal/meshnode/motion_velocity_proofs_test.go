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
	"distributed_world_engine/profiles/mmo"
)

func TestMMOAcknowledgedMotionVelocityInput(t *testing.T) {
	for _, lost := range []bool{false, true} {
		name := "acknowledged"
		if lost {
			name = "unknown"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
			game, player, fixture := durableMMOInputFixtureMode(t, ctx, kv,
				velocityInputMode{dualIngress: true, ownerHint: true, guarded: true})
			node := fixture.nodes[1]
			node.config.DurableMotionAckVelocity = true
			node.config.TickInterval = time.Millisecond
			begin := profile.InputRequest{ID: "drive", Velocity: foundation.Vec2{X: 1}}
			if err := game.Input(ctx, player, begin); err != nil {
				t.Fatal(err)
			}
			kv.assertCalls(t, 0, 1, 1)
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			before := readTickMover(t, node, player)
			input := profile.InputRequest{ID: "speed-after-ack", Velocity: foundation.Vec2{X: 2}}
			kv.loseAck.Store(lost)
			calls := fixture.peerRequests.Load()
			err := game.Input(ctx, player, input)
			if lost && !errors.Is(err, profilemesh.ErrUnavailable) || !lost && err != nil {
				t.Fatalf("lost_ack=%t, response=%v", lost, err)
			}
			kv.assertCalls(t, 0, 0, 1)
			if fixture.peerRequests.Load()-calls != 1 {
				t.Fatal("input did not make exactly one authenticated local Worker request")
			}
			counters := &node.load.motionVelocity
			if lost && counters.unknown.Load() != 1 || !lost && counters.hit.Load() != 1 {
				t.Fatal("unexpected proof result metric")
			}

			// The same operation can replay through the normal path, including
			// after the first request lost its acknowledgement.
			if err := game.Input(ctx, player, input); err != nil {
				t.Fatal(err)
			}
			kv.assertCalls(t, 0, 1, 0)
			applied := readTickMover(t, node, player)
			if applied.Authority != before.Authority || applied.Fencing != before.Fencing ||
				applied.State.Version != before.State.Version+1 || applied.State.ViewVersion != before.State.ViewVersion ||
				applied.State.Velocity != input.Velocity || applied.State.Position != before.State.Position {
				t.Fatal("motion proof input did not preserve sole authority and exactly one private update")
			}

			// A fresh proof for a duplicate incurs one known failed CAS and
			// returns the existing receipt through the original exact read.
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if err := game.Input(ctx, player, input); err != nil {
				t.Fatal(err)
			}
			kv.assertCalls(t, 0, 1, 1)
			if counters.compareFallback.Load() != 1 {
				t.Fatal("missing receipt compare fallback")
			}

			// A defeated entity's current business guard still beats even an
			// existing receipt, and the proof must never answer for the store.
			defeatVelocityPlayer(t, ctx, node, readTickMover(t, node, player))
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if err := game.Input(ctx, player, input); !errors.Is(err, mmo.ErrDefeated) {
				t.Fatalf("guard failed to precede replay: %v", err)
			}
			kv.assertCalls(t, 0, 1, 0)
			if counters.inapplicable.Load() != 1 {
				t.Fatal("missing rejected proof metric")
			}
		})
	}
}

func TestMotionVelocityProofGenerationExpiresAndConsumesOnce(t *testing.T) {
	ctx := context.Background()
	node := newTickFixture(t, authoritykv.NewMemory())
	row := tickMover(t, node)
	node.config.DurableMotionAckVelocity = true
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	id := row.Authority.Entity
	proofs := &node.velocityProofs
	expiry := proofs.expires
	if _, found := proofs.take(id, expiry.Add(-time.Nanosecond)); !found {
		t.Fatal("first use lost a positively acknowledged proof before expiry")
	}
	if _, found := proofs.take(id, expiry.Add(-time.Nanosecond)); found || proofs.bytes != 0 {
		t.Fatal("an already consumed proof could be used again")
	}

	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if proofs.bytes == 0 || len(proofs.rows) != 1 {
		t.Fatal("next motion generation did not independently acquire proof")
	}
	if _, found := proofs.take(id, proofs.expires); found || proofs.rows != nil || proofs.bytes != 0 {
		t.Fatal("expired proof generation remained usable or retained canonical bytes")
	}
}
