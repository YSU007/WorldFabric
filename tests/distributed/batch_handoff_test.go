package distributed_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	v1 "distributed_world_engine/management/v1"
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
			addresses := authorityAddresses(t, 2)
			cluster.westProcess.stop()
			cluster.eastProcess.stop()
			cluster.westProcess = cluster.startWorkerAtStore("west-batch-observation", "west", cluster.store,
				"-management-listen", addresses[0])
			cluster.eastProcess = cluster.startWorkerAtStore("east-batch-observation", "east", cluster.store,
				"-management-listen", addresses[1])
			diagnostics, err := v1.NewClient("http://"+addresses[0], cluster.client)
			if err != nil {
				t.Fatal(err)
			}
			target, err := v1.NewClient("http://"+addresses[1], cluster.client)
			if err != nil {
				t.Fatal(err)
			}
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
			for _, member := range entities {
				row, err := store.GetActive(cluster.ctx, member.Entity)
				if err != nil || row.Migration == nil {
					t.Fatalf("cannot confirm the committed batch member: %+v %v", row, err)
				}
				verifyNativeBatchCommit(cluster, store, row, diagnostics, target)
			}
			if scenario.dropActivation {
				failures, err := diagnostics.Events(cluster.ctx, v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space,
					Worker: "west", Type: "authority.activation.notice.failed"})
				if err != nil || len(failures.Events) != len(entities) {
					t.Fatalf("failed notification did not report each committed member: %+v %v", failures, err)
				}
				for _, event := range failures.Events {
					proof, err := store.InspectMigration(cluster.ctx, event.EntityID, event.MigrationID)
					payload := event.Payload.(map[string]any)
					if err != nil || proof.Evidence != authority.MigrationEvidenceTerminal ||
						event.EventClass != v1.EventClassDiagnostic || payload["reason"] != "batch_activation_http_error" ||
						payload["stage"] != "COMMITTED" || payload["peerStatus"] != float64(http.StatusServiceUnavailable) ||
						payload["revision"] != strconv.FormatInt(proof.Revision, 10) {
						t.Fatalf("failed batch notice contradicted committed member: %+v %+v %v", proof, event, err)
					}
				}
				for _, member := range entities {
					row, err := store.GetActive(cluster.ctx, member.Entity)
					if err != nil || row.Migration == nil {
						t.Fatalf("cannot confirm target row: %+v %v", row, err)
					}
					// A target tick can hold a Ready row across the source commit.
					// Its local continuation may publish first. A tick whose first
					// read already sees the commit reconciles directly.
					recovered := requireHandoffActivation(cluster, target, row, "work_reconciliation", "local_commit")
					if recovered.TraceID != "" || recovered.SpanID != "" {
						t.Fatalf("independent target publication invented an RPC span: %+v", recovered)
					}
					if member.Entity == entities[0].Entity && os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
						method := recovered.Payload.(map[string]any)["method"].(string)
						runStudioMotionBrowser(cluster, addresses, "shows target publication after a batch activation was refused",
							"WF_STUDIO_HANDOFF_MIGRATION="+row.Migration.ID, "WF_STUDIO_HANDOFF_ENTITY="+strconv.FormatUint(uint64(member.Entity), 10),
							"WF_STUDIO_HANDOFF_ACTIVATION_METHOD="+method)
					}
				}
				t.Logf("one rejected batch notification retained all %d canonical member outcomes with recovered target projection", len(failures.Events))
			}
		})
	}
}

func verifyNativeBatchCommit(c *authorityCluster, store *authority.Store, row authority.Record, west, east *v1.Client) {
	t := c.t
	t.Helper()
	proof, err := store.InspectMigration(c.ctx, row.Authority.Entity, row.Migration.ID)
	if err != nil || proof.Evidence != authority.MigrationEvidenceTerminal || proof.Metadata == nil || proof.Metadata.Stage != authority.Committed {
		t.Fatalf("batch migration did not preserve canonical committed proof: %+v %v", proof, err)
	}
	query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Entity: row.Authority.Entity,
		MigrationID: row.Migration.ID, Type: "authority.handoff.stage"}
	waitFor(t, c.ctx, "native batch commit matches canonical transaction", func(ctx context.Context) error {
		var commits []v1.Event
		for _, reader := range []struct {
			name foundation.NodeID
			api  *v1.Client
		}{{"west", west}, {"east", east}} {
			query.Worker = reader.name
			events, err := reader.api.Events(ctx, query)
			if err != nil {
				return err
			}
			for _, event := range events.Events {
				if payload, _ := event.Payload.(map[string]any); payload["stage"] == "COMMITTED" {
					commits = append(commits, event)
				}
			}
		}
		if len(commits) == 0 {
			return fmt.Errorf("batch commit for %s has not been published", row.Migration.ID)
		}
		if len(commits) != 1 {
			t.Fatalf("the same real batch commit was published by more than one source: %+v", commits)
		}
		event := commits[0]
		payload := event.Payload.(map[string]any)
		if event.EventOrigin != v1.NativeRuntimeEvent || event.EventClass != v1.EventClassLifecycle ||
			event.MigrationID != row.Migration.ID || event.CorrelationID != row.Migration.ID ||
			event.Epoch != row.Authority.Epoch || event.CellID != row.Authority.Cell ||
			payload["revision"] != strconv.FormatInt(proof.Revision, 10) {
			t.Fatalf("batch native event diverged from canonical authority: event=%+v proof=%+v", event, proof)
		}
		return nil
	})
}
