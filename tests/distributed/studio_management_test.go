package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStudioManagementObservesDurableWorkers(t *testing.T) {
	cluster := startAuthorityCluster(t, func(c *mesh.Config) { c.ReplicaSpatialIndex = true })
	addrs := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-management", "west", cluster.store, "-management-listen", addrs[0])
	cluster.eastProcess = cluster.startWorkerAtStore("east-management", "east", cluster.store, "-management-listen", addrs[1])
	sources := make([]v1.Backend, 0, len(addrs))
	for _, addr := range addrs {
		b, err := v1.NewClient("http://"+addr, cluster.client)
		if err != nil {
			t.Fatal(err)
		}
		sources = append(sources, b)
	}
	source, err := studio.NewCluster(sources)
	if err != nil {
		t.Fatal(err)
	}
	var caps v1.Capabilities
	waitFor(t, cluster.ctx, "Studio Worker capabilities", func(ctx context.Context) error {
		var err error
		caps, err = source.Capabilities(ctx)
		return err
	})
	if caps.Mode != "durable-mesh" || len(caps.Spaces) != 1 || len(caps.Spaces[0].Cells) != 2 {
		t.Fatalf("wrong Worker capabilities %+v", caps)
	}
	a := cluster.spawn(cluster.west, "traveler", -8)
	b := cluster.spawn(cluster.east, "resident", 12)
	q := v1.Query{World: caps.WorldID, Space: caps.Spaces[0].ID, Bounds: cluster.config.Bounds, Limit: 16}
	waitFor(t, cluster.ctx, "both published Worker projections", func(ctx context.Context) error {
		page, err := source.Snapshot(ctx, q)
		if err != nil {
			return err
		}
		if len(page.Entities) != 2 || !hasPublishedAuthority(page.Entities, a.Entity, "west", a.Epoch) ||
			!hasPublishedAuthority(page.Entities, b.Entity, "east", b.Epoch) || page.TotalEntities != nil || page.Tick != nil {
			return fmt.Errorf("unexpected projection %+v", page)
		}
		return nil
	})
	q.Worker = "east"
	page, err := source.Snapshot(cluster.ctx, q)
	if err != nil || len(page.Entities) != 1 || page.Entities[0].ID != b.Entity || page.CountScope != "worker-projection" {
		t.Fatalf("Worker filter %+v %v", page, err)
	}
	timer := mesh.TimerRequest{
		ID: "studio-inspection-timer", At: time.Now().UTC().Add(time.Minute),
		Command: entity.Command{Target: a.Entity, Kind: entity.SetComponent, Key: "arrival",
			Component: entity.Component{Public: true, Data: []byte("reached")}},
	}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	before, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || before.AuthorityWorker != "west" || before.Timers == nil || len(*before.Timers) != 1 {
		t.Fatalf("canonical west entity %+v %v", before, err)
	}
	move := moveRequest("studio-inspection-handoff", a.Entity, 7)
	migrated := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, migrated, a.Entity, "east", a.Epoch+1)
	receipt, err := source.Receipt(cluster.ctx, q.World, q.Space, a.Entity, move.ID)
	if err != nil || !receipt.Found || receipt.Outcome != "applied" || receipt.Epoch != migrated.Epoch || receipt.ID != move.ID {
		t.Fatalf("durable command receipt %+v %v", receipt, err)
	}
	absent, err := source.Receipt(cluster.ctx, q.World, q.Space, a.Entity, "unknown-operation")
	if err != nil || absent.Found || absent.Outcome != "" {
		t.Fatalf("missing receipt %+v %v", absent, err)
	}
	q.Worker = ""
	waitFor(t, cluster.ctx, "Studio reconciles east authority on both Worker publications", func(ctx context.Context) error {
		page, err := source.Snapshot(ctx, q)
		if err != nil {
			return err
		}
		if len(page.Entities) != 2 || !hasPublishedAuthority(page.Entities, a.Entity, "east", migrated.Epoch) {
			return fmt.Errorf("Worker projections still transferring: %+v", page)
		}
		return nil
	})
	after, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || after.ID != before.ID || after.AuthorityWorker != "east" || after.SpatialCell != "east" ||
		after.Epoch != migrated.Epoch || after.Timers == nil || len(*after.Timers) != 1 ||
		(*after.Timers)[0].ID != (*before.Timers)[0].ID {
		t.Fatalf("canonical east entity %+v %v", after, err)
	}
	metrics, err := source.Diagnostics(cluster.ctx, q.World, q.Space)
	if err != nil {
		t.Fatal(err)
	}
	ready := map[string]bool{}
	for _, m := range metrics {
		if m.Name == "worker.ready" && m.Value == "1" {
			ready[m.Scope] = true
		}
	}
	if !ready["west"] || !ready["east"] {
		t.Fatalf("Worker readiness does not include both processes: %+v", metrics)
	}
	failedAt := time.Now()
	cluster.eastProcess.stop()
	if _, err := source.Snapshot(cluster.ctx, q); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("lost Worker presented as a healthy cluster: %v", err)
	}
	surviving, err := sources[0].Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || surviving.AuthorityWorker != "east" || surviving.Timers == nil || len(*surviving.Timers) != 1 {
		t.Fatalf("canonical state during outage %+v %v", surviving, err)
	}
	cluster.eastProcess = cluster.startWorkerAtStore("east-management-restart", "east", cluster.store, "-management-listen", addrs[1])
	recovered := cluster.awaitCommand(cluster.east, moveRequest("studio-inspection-recovered", a.Entity, 9))
	requireAuthority(t, recovered, a.Entity, "east", migrated.Epoch+1)
	waitFor(t, cluster.ctx, "Studio resyncs after Worker restart", func(ctx context.Context) error {
		page, err := source.Snapshot(ctx, q)
		if err != nil {
			return err
		}
		if page.InstanceID == caps.InstanceID || !hasPublishedAuthority(page.Entities, a.Entity, "east", recovered.Epoch) {
			return fmt.Errorf("Worker recovery has not reached the Studio baseline: %+v", page)
		}
		return nil
	})
	afterRestart, err := source.Entity(cluster.ctx, q.World, q.Space, a.Entity)
	if err != nil || afterRestart.ID != before.ID || afterRestart.Position.X != 9 || afterRestart.Timers == nil ||
		len(*afterRestart.Timers) != 1 || (*afterRestart.Timers)[0].ID != (*before.Timers)[0].ID {
		t.Fatalf("canonical state after Worker restart %+v %v", afterRestart, err)
	}
	t.Logf("Worker loss to observed managed recovery: %s", time.Since(failedAt))

}

func hasPublishedAuthority(entities []v1.Entity, id foundation.EntityID, node foundation.NodeID, epoch foundation.Epoch) bool {
	for _, entity := range entities {
		if entity.ID == id && entity.AuthorityWorker == node && entity.Epoch == epoch {
			return true
		}
	}
	return false
}
