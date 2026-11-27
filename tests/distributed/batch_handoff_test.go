package distributed_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestBatchMotionHandoffPeerFaults(t *testing.T) {
	for _, scenario := range []struct {
		name           string
		dropReady      bool
		legacyPeer     bool
		dropActivation bool
	}{
		{name: "lost-batch-ready-ack", dropReady: true},
		{name: "legacy-ready-endpoint", legacyPeer: true},
		{name: "lost-batch-activation-notice", dropActivation: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			const tickInterval = 2 * time.Second
			cluster := startAuthorityCluster(t, func(config *mesh.Config) {
				config.TickInterval = tickInterval
				config.DurableHandoffBatch = true
				config.ScopedWorkIndex = true
				config.RevisionedWorkIndex = true
			})
			cluster.eastProxy.dropNextBatchReady.Store(scenario.dropReady)
			cluster.eastProxy.rejectBatchReady.Store(scenario.legacyPeer)
			cluster.eastProxy.rejectBatchActivation.Store(scenario.dropActivation)
			backend, err := authoritykv.NewEtcd([]string{cluster.store}, nil)
			if err != nil {
				t.Fatal(err)
			}
			store, err := authority.New(backend, authority.Namespace(cluster.config.World, cluster.config.Space))
			if err != nil {
				t.Fatal(err)
			}
			var entities [5]mesh.Authority
			for i := range entities {
				input := entity.Spec{Kind: "moving-unit", Position: foundation.Vec2{X: -1, Y: float64(i)}, Velocity: foundation.Vec2{X: 1}}
				if err := cluster.call(cluster.ctx, cluster.west, "/v1/spawn", input, &entities[i]); err != nil {
					t.Fatal(err)
				}
			}
			toPreserve := mesh.TimerRequest{ID: "keep", At: time.Now().Add(time.Hour), Command: entity.Command{
				Target: entities[0].Entity, Kind: entity.SetComponent, Key: "later",
				Component: entity.Component{Data: []byte("preserve across batch")},
			}}
			if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", toPreserve, nil); err != nil {
				t.Fatal(err)
			}
			waitFor(t, cluster.ctx, "all members of the motion group to transfer", func(ctx context.Context) error {
				for _, start := range entities {
					got, err := store.Get(ctx, start.Entity)
					if err != nil {
						return err
					}
					transfer := got.Migration
					if got.Authority.Node != "east" || got.Authority.Epoch != start.Epoch+1 || transfer == nil ||
						(transfer.Stage != authority.Committed && transfer.Stage != authority.Forwarding) ||
						transfer.Destination.Position.X != 1 || transfer.Destination.Version != 2 ||
						transfer.TargetEpoch != got.Authority.Epoch || transfer.TargetFencing != got.Fencing {
						return fmt.Errorf("entity %d is still transferring or advanced twice: %+v", start.Entity, got)
					}
					if start.Entity == entities[0].Entity && (len(got.Timers) != 1 ||
						got.Timers[0].ID != toPreserve.ID || !got.Timers[0].At.Equal(toPreserve.At)) {
						t.Fatalf("future timer did not survive migration: %+v", got.Timers)
					}
				}
				return nil
			})
			if calls := cluster.eastProxy.batchReadyCalls.Load(); calls != 1 {
				t.Fatalf("expected one peer request for the motion cohort, got %d", calls)
			}
			if scenario.dropReady && cluster.eastProxy.batchDrops.Load() != 1 {
				t.Fatal("test did not intercept the successful batch Ready response")
			}
			// The new owner may already have integrated later ticks. The
			// recorded migration above proves the exact handoff position.
			eastSide := foundation.Bounds{Min: foundation.Vec2{Y: -.1}, Max: foundation.Vec2{X: 32, Y: .1}}
			waitFor(t, cluster.ctx, "the old ingress to publish one migrating view", func(ctx context.Context) error {
				var views []entity.View
				if err := cluster.call(ctx, cluster.west, "/v1/query", eastSide, &views); err != nil {
					return err
				}
				if len(views) != 1 || views[0].ID != entities[0].Entity || views[0].Version < 2 || views[0].Position.X < 1 {
					return fmt.Errorf("waiting for the transferred entity view: %+v", views)
				}
				if scenario.dropActivation && cluster.eastProxy.batchActivationDrops.Load() != 1 {
					return fmt.Errorf("waiting for the proxy to drop the batch activation notice")
				}
				return nil
			})
		})
	}
}
