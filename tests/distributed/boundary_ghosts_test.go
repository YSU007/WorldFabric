package distributed_test

import (
	"context"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "boundary-ghost-admin-test"
		config.CacheMaxAge = 800 * time.Millisecond
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.BoundaryGhostMargin = 22
	})
	ports := authorityAddresses(t, 3)
	westOps, eastOps, gatewayEndpoint := "http://"+ports[0], "http://"+ports[1], "http://"+ports[2]
	tap := startSupplierReplicaTap(t, c.east, c.config.Secret)
	startEast := func(name string) {
		c.eastProcess.stop()
		c.eastProcess = startService(t, c.work, name, c.world,
			"-mesh", c.configPath, "-node", "east", "-listen", strings.TrimPrefix(c.east, "http://"),
			"-advertise", tap.endpoint, "-store", c.store, "-ops-listen", ports[1])
		waitHealthy(t, c.ctx, name, c.client, c.east, c.eastProcess)
	}
	c.westProcess.stop()
	startEast("east-boundary-supplier")
	c.westProcess = c.startWorkerAtStore("west-boundary-requester", "west", c.store, "-ops-listen", ports[0])
	_, store := failoverStore(t, c.config, []string{c.store})

	npc := mesh.Authority{}
	spec := entity.Spec{Kind: mmo.KindNPC, Position: foundation.Vec2{},
		Components: map[string]entity.Component{
			"public":  {Public: true, Data: []byte("boundary")},
			"private": {Data: []byte("server-only")},
		}}
	if err := c.call(c.ctx, c.east, "/v1/spawn", spec, &npc); err != nil {
		t.Fatal(err)
	}
	requireAuthority(t, npc, npc.Entity, "east", 1)
	original := failoverRecord(t, c.ctx, store, npc.Entity)
	west, err := store.Member(c.ctx, "west")
	if err != nil {
		t.Fatal(err)
	}
	requester := mesh.Identity{Node: west.Node, Incarnation: west.Incarnation}
	supplier := mesh.Identity{Node: npc.Node, Incarnation: npc.Incarnation}
	initial := c.topology(c.west)
	const replicasGauge = "dwe_world_boundary_ghost_replicas"
	const hitsCounter = "dwe_world_boundary_ghost_aoi_hits_total"
	awaitGauge := func(endpoint, metric string, want int) {
		t.Helper()
		waitFor(t, c.ctx, metric, func(ctx context.Context) error {
			got, err := replicaLeaseGauge(ctx, c.client, endpoint, metric)
			if err != nil || got != want {
				return fmt.Errorf("%s=%d want %d: %v", metric, got, want, err)
			}
			return nil
		})
	}
	awaitGauge(westOps, replicasGauge, 1)
	awaitGauge(eastOps, supplierLeaseGauge, 1)
	firstLease := tap.onlyLeaseForNPC(t, npc, requester, supplier, 0)
	if anonymous, _ := tap.readCounts(); anonymous != 0 {
		t.Fatal("automatic boundary replication used an anonymous fallback")
	}
	var westFeed mesh.ReplicaFrame
	if err := mesh.Call(c.ctx, c.client, c.west, "/internal/v1/replica", c.config.Secret,
		mesh.ReplicaRequest{Bounds: initial.Bounds, TopologyVersion: initial.Version}, &westFeed); err != nil ||
		len(westFeed.Changes) != 0 {
		t.Fatal("boundary mirror contaminated the local authoritative feed")
	}
	seen := c.awaitView(c.west, authorityRegion(0), npc.Entity, 0, "public", "boundary")
	if _, found := seen.Components["private"]; found {
		t.Fatal("anonymous mesh query exposed the private authority component")
	}
	if anonymous, _ := tap.readCounts(); anonymous == 0 {
		t.Fatal("stateless query bypassed its original remote replica path")
	}
	awaitGauge(westOps, hitsCounter, 0)

	const join = "native-boundary-ghost-gateway-token"
	gatewayProc := startService(t, c.work, "gateway-boundary-ghost", buildGateway(t, c), "-listen", ports[2],
		"-mesh", c.configPath, "-worlds", c.west, "-join-token", join, "-retain-remote-regions")
	waitHealthy(t, c.ctx, "gateway using Worker boundary strips", c.client, gatewayEndpoint, gatewayProc)
	var player gateway.JoinResponse
	if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/join", join, profile.JoinRequest{
		Name: "near-boundary", Position: foundation.Vec2{X: -1},
	}, &player); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "real Gateway observes the held boundary Ghost", func(ctx context.Context) error {
		var observation gateway.ObserveResponse
		if err := mesh.Call(ctx, c.client, gatewayEndpoint, "/v1/observe", player.Token, gateway.ObserveRequest{}, &observation); err != nil {
			return err
		}
		var matches int
		for _, position := range observation.Positions {
			if position.Entity == npc.Entity {
				matches++
			}
		}
		hits, err := replicaLeaseGauge(ctx, c.client, westOps, hitsCounter)
		if err != nil || hits == 0 || matches != 1 {
			return fmt.Errorf("held Ghost hits=%d matching client positions=%d: %v", hits, matches, err)
		}
		return nil
	})
	if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/leave", player.Token, mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}

	c.awaitCommand(c.east, moveRequest("ghost-delta", npc.Entity, 2))
	waitFor(t, c.ctx, "same background lease delivers updated projection", func(context.Context) error {
		if !sawNativeBoundaryChange(tap, firstLease, supplier, initial.Version, npc.Entity, 2, false) {
			return fmt.Errorf("supplier did not publish changed Ghost")
		}
		return nil
	})
	c.awaitCommand(c.east, moveRequest("leave-boundary-strip", npc.Entity, 31))
	awaitGauge(westOps, replicasGauge, 0)
	waitFor(t, c.ctx, "same background lease removes the departed Ghost", func(context.Context) error {
		if !sawNativeBoundaryChange(tap, firstLease, supplier, initial.Version, npc.Entity, 0, true) {
			return fmt.Errorf("missing supplier removal")
		}
		return nil
	})

	c.awaitCommand(c.east, moveRequest("return-for-boundary-change", npc.Entity, 2))
	awaitGauge(westOps, replicasGauge, 1)
	plan, edge := chunkBoundaryPlan(t, initial, "boundary-ghost-reassign", 8, c.config.ChunkSize)
	if edge != 8 {
		t.Fatalf("unexpected Chunk-aligned cutoff %g", edge)
	}
	newLayout := c.applyPlan(c.west, plan)
	requireGeometryPublication(t, newLayout, initial, plan.ID, 2)
	after := failoverRecord(t, c.ctx, store, npc.Entity)
	requireAuthority(t, after.Authority, npc.Entity, "west", npc.Epoch+1)
	if after.Fencing == "" || after.Fencing == original.Fencing || string(after.State.Components["private"].Data) != "server-only" {
		t.Fatal("topology transfer failed to preserve authoritative state under a new fence")
	}
	awaitGauge(westOps, replicasGauge, 0)
	c.awaitView(c.west, authorityRegion(2), npc.Entity, 2, "public", "boundary")

	startEast("east-boundary-replacement")
	fresh := c.spawn(c.east, mmo.KindNPC, 10)
	newSupplier := mesh.Identity{Node: fresh.Node, Incarnation: fresh.Incarnation}
	if newSupplier == supplier {
		t.Fatal("supplier restart reused its incarnation")
	}
	awaitGauge(westOps, replicasGauge, 1)
	lease := tap.lastLeaseForNPC(t, fresh, requester, newSupplier, 10)
	if lease == firstLease {
		t.Fatal("replacement inherited a retired supplier lease")
	}
	if err := c.westProcess.command.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.westProcess.done:
		if c.westProcess.waitErr != nil {
			t.Fatalf("gracefully stop requester: %v", c.westProcess.waitErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("requester did not finish bounded shutdown")
	}
	waitFor(t, c.ctx, "graceful stop releases the Worker-owned hold", func(context.Context) error {
		if !tap.hasReleased(lease) {
			return fmt.Errorf("supplier has not received the release")
		}
		return nil
	})
	awaitGauge(eastOps, supplierLeaseGauge, 0)
	t.Log("witnessed automatic pre-observer hold, Gateway consumption, delta, removal, topology fencing, restart and explicit release")
}

func sawNativeBoundaryChange(tap *supplierReplicaTap, id string, supplier mesh.Identity, layout uint64,
	entityID foundation.EntityID, x float64, removed bool,
) bool {
	tap.mu.Lock()
	defer tap.mu.Unlock()
	for _, reply := range tap.leased {
		if reply.lease.LeaseID != id || reply.lease.Supplier != supplier || reply.frame.Generation != supplier.Incarnation ||
			reply.lease.TopologyVersion != layout || reply.frame.Reset {
			continue
		}
		for _, change := range reply.frame.Changes {
			if change.ID == entityID && ((removed && change.Replica == nil) ||
				(!removed && change.Replica != nil && change.Replica.Owner == "east" && change.Replica.View.Position.X == x)) {
				return true
			}
		}
	}
	return false
}
