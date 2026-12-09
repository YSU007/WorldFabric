package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	v1 "distributed_world_engine/management/v1"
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
		config.SpatialTileDepth = 4
	})
	ports := authorityAddresses(t, 6)
	westOps, eastOps, gatewayEndpoint := "http://"+ports[0], "http://"+ports[1], "http://"+ports[2]
	tap := startSupplierReplicaTap(t, c.east, c.config.Secret)
	startEast := func(name string) {
		c.eastProcess.stop()
		c.eastProcess = startService(t, c.work, name, c.world,
			"-mesh", c.configPath, "-node", "east", "-listen", strings.TrimPrefix(c.east, "http://"),
			"-advertise", tap.endpoint, "-store", c.store, "-ops-listen", ports[1], "-management-listen", ports[5])
		waitHealthy(t, c.ctx, name, c.client, c.east, c.eastProcess)
	}
	c.westProcess.stop()
	startEast("east-boundary-supplier")
	c.westProcess = c.startWorkerAtStore("west-boundary-requester", "west", c.store, "-ops-listen", ports[0], "-management-listen", ports[3])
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
	management, err := v1.NewClient("http://"+ports[3], c.client)
	if err != nil {
		t.Fatal(err)
	}
	cursor := v1.EventCursor{}
	waitGhostEvent := func(kind string) v1.Event {
		t.Helper()
		var matched v1.Event
		waitFor(t, c.ctx, "native west boundary "+kind, func(ctx context.Context) error {
			page, err := management.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: "west",
				Entity: npc.Entity, Type: kind, After: cursor})
			if err != nil {
				return err
			}
			for _, event := range page.Events {
				if event.EventOrigin == v1.NativeRuntimeEvent && event.WorkerID == "west" && event.CellID == "west" &&
					event.TopologyVersion == initial.Version && event.Epoch == npc.Epoch {
					payload, ok := event.Payload.(map[string]any)
					if !ok || payload["scope"] != "boundary_hold" || payload["supplierWorker"] != "east" || payload["authorityCell"] != "east" {
						return fmt.Errorf("invalid boundary Ghost event attribution: %+v", event)
					}
					matched = event
					cursor = v1.EventCursor{Generation: event.SourceGeneration, Sequence: event.Sequence, Dropped: page.Next.Dropped}
					return nil
				}
			}
			return fmt.Errorf("missing validated %s event: %+v", kind, page)
		})
		return matched
	}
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
	// Boundary hold and the worker publication become observable through
	// independent readiness fences. Only an unavailable read is retryable.
	waitFor(t, c.ctx, "West's first available tile publication with its boundary Ghost", func(ctx context.Context) error {
		tiles, err := management.WithInstance(west.Incarnation).SpatialTiles(ctx, v1.TileQuery{
			World: c.config.World, Space: c.config.Space, Worker: "west", Width: 1, Height: 1,
		})
		if errors.Is(err, v1.ErrUnavailable) {
			return err
		}
		if err != nil {
			t.Fatalf("unexpected West tile response: %v", err)
		}
		if tiles.Coverage != v1.TileCoverageWorker || tiles.ProjectedCount != 0 || len(tiles.Tiles) != 1 || tiles.Tiles[0].ProjectedCount != 0 {
			t.Fatalf("West published a Ghost as an authoritative tile occupant: %+v", tiles)
		}
		return nil
	})
	t.Log("West has one actual boundary Ghost and zero published tile occupants")
	caps, err := management.Capabilities(c.ctx)
	if err != nil || !slices.Contains(caps.Diagnostics, "ghost.boundary.replicas") || !slices.Contains(caps.Queries, v1.BoundaryGhostQuery) {
		t.Fatalf("missing boundary Ghost diagnostics capability: %+v, %v", caps.Diagnostics, err)
	}
	awaitManagedMetric := func(name, unit, kind string, minValue int) {
		t.Helper()
		waitFor(t, c.ctx, "Management "+name, func(ctx context.Context) error {
			samples, err := management.Diagnostics(ctx, c.config.World, c.config.Space)
			if err != nil {
				return err
			}
			for _, sample := range samples {
				value, err := strconv.Atoi(sample.Value)
				if sample.Name == name && sample.Unit == unit && sample.Type == kind && sample.Source == "meshnode.worker" &&
					sample.Scope == "west" && sample.InstanceID == west.Incarnation && !sample.SampledAt.IsZero() && err == nil &&
					value >= minValue {
					return nil
				}
			}
			return fmt.Errorf("no matching sample for %s with value >= %d: %+v", name, minValue, samples)
		})
	}
	if !slices.Contains(caps.Queries, v1.BoundaryGhostRegionsQuery) {
		t.Fatal("Worker did not advertise its independently readable boundary regions")
	}
	awaitRegionCount := func(want uint64) {
		t.Helper()
		waitFor(t, c.ctx, "actual Worker boundary region publication", func(ctx context.Context) error {
			result, err := management.WithInstance(caps.InstanceID).BoundaryGhostRegions(ctx, c.config.World, c.config.Space)
			if err != nil {
				return err
			}
			if len(result.Regions) != 1 || len(result.Sources) != 1 || result.Sources[0].Status != "complete" {
				return fmt.Errorf("boundary coverage is not complete: %+v", result)
			}
			region := result.Regions[0]
			if region.ReplicaCount == nil || *region.ReplicaCount != want || region.ReplicaWorker != "west" ||
				region.SupplierWorker != "east" || region.SourceCell != "east" ||
				region.Bounds.Min.X != 0 || region.Bounds.Max.X != c.config.BoundaryGhostMargin {
				return fmt.Errorf("unexpected counted corridor: %+v", region)
			}
			return nil
		})
	}
	awaitRegionCount(1)
	if _, err := management.WithInstance("wrong-boundary-generation").BoundaryGhostRegions(c.ctx, c.config.World, c.config.Space); !errors.Is(err, v1.ErrNotFound) && !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("boundary region accepted a different instance: %v", err)
	}
	awaitManagedMetric("ghost.boundary.replicas", "replica", "gauge", 1)
	awaitManagedMetric("ghost.boundary.strips", "strip", "gauge", 1)
	waitFor(t, c.ctx, "received boundary application bytes match the exact supplier responses", func(ctx context.Context) error {
		samples, err := management.Diagnostics(ctx, c.config.World, c.config.Space)
		if err != nil {
			return err
		}
		var bytes, responses uint64
		for _, sample := range samples {
			if sample.Scope != "west" || sample.InstanceID != west.Incarnation || sample.Type != "counter" {
				continue
			}
			switch {
			case sample.Name == "ghost.boundary.payload_bytes" && sample.Unit == "byte":
				bytes, err = strconv.ParseUint(sample.Value, 10, 64)
			case sample.Name == "ghost.boundary.payload_responses" && sample.Unit == "response":
				responses, err = strconv.ParseUint(sample.Value, 10, 64)
			}
			if err != nil {
				return err
			}
		}
		if responses == 0 {
			return fmt.Errorf("waiting for a decoded boundary reply")
		}
		tap.mu.Lock()
		defer tap.mu.Unlock()
		var observedResponses, observedBytes uint64
		for _, reply := range tap.leased {
			if reply.lease.Requester != requester || reply.lease.Supplier != supplier {
				continue
			}
			observedBytes += uint64(reply.bodyBytes)
			observedResponses++
			if observedResponses == responses {
				if observedBytes != bytes {
					return fmt.Errorf("boundary Worker received %d bytes, supplier sent %d over %d replies", bytes, observedBytes, responses)
				}
				t.Logf("actual Worker recorded %d application bytes across %d supplier responses", bytes, responses)
				return nil
			}
		}
		return fmt.Errorf("only %d matching supplier responses for a %d-response counter", observedResponses, responses)
	})
	created := waitGhostEvent("ghost.created")
	awaitReplica := func(wantPresent bool, viewVersion uint64) {
		t.Helper()
		waitFor(t, c.ctx, "exact fresh Worker-held Ghost via Management", func(ctx context.Context) error {
			result, err := management.WithInstance(caps.InstanceID).BoundaryGhosts(ctx, c.config.World, c.config.Space, npc.Entity)
			if err != nil {
				return err
			}
			if len(result.Sources) != 1 || result.Sources[0].Status != "complete" || result.Sources[0].WorkerID != "west" {
				return fmt.Errorf("incomplete Worker scope: %+v", result.Sources)
			}
			if !wantPresent && len(result.Replicas) == 0 {
				return nil
			}
			if wantPresent && len(result.Replicas) == 1 {
				replica := result.Replicas[0]
				if replica.ReplicaCell == "west" && replica.ReplicaWorker == "west" && replica.SourceCell == "east" &&
					replica.SupplierWorker == "east" && replica.Epoch == npc.Epoch && uint64(replica.ViewVersion) >= viewVersion {
					return nil
				}
			}
			return fmt.Errorf("unexpected retained Ghost state: %+v", result)
		})
	}
	awaitReplica(true, 1)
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
		"-mesh", c.configPath, "-worlds", c.west, "-join-token", join, "-retain-remote-regions",
		"-management-listen", ports[4], "-management-id", "boundary-gateway")
	waitHealthy(t, c.ctx, "gateway using Worker boundary strips", c.client, gatewayEndpoint, gatewayProc)
	var player gateway.JoinResponse
	if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/join", join, profile.JoinRequest{
		Name: "near-boundary", Position: foundation.Vec2{X: -1},
	}, &player); err != nil {
		t.Fatal(err)
	}
	var observerRef string
	waitObserverEvent := func(kind, reason string) {
		t.Helper()
		waitFor(t, c.ctx, kind+" for committed regional observer", func(ctx context.Context) error {
			page, err := management.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: "west", Type: kind})
			if err != nil {
				return err
			}
			for _, event := range page.Events {
				payload, ok := event.Payload.(map[string]any)
				if !ok || payload["scope"] != "regional_hold" || event.EventOrigin != v1.NativeRuntimeEvent || event.WorkerID != "west" {
					continue
				}
				ref, ok := payload["observerRef"].(string)
				if !ok || len(ref) != 32 || reason != "" && payload["reason"] != reason {
					continue
				}
				if observerRef == "" {
					observerRef = ref
				}
				if ref == observerRef {
					return nil
				}
			}
			return fmt.Errorf("no native observer event in the committed real query: %+v", page)
		})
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
	awaitManagedMetric("ghost.boundary.aoi_hits", "contribution", "counter", 1)
	gatewayRead, err := v1.NewClient("http://"+ports[4], c.client)
	if err != nil {
		t.Fatal(err)
	}
	sampled, err := gatewayRead.PlayerObserver(c.ctx, c.config.World, c.config.Space, player.Entity)
	if err != nil || sampled.Membership == nil || sampled.Membership.WorkerRead == nil ||
		sampled.Membership.WorkerRead.BoundaryContributions != 1 || sampled.Membership.WorkerRead.BoundaryCandidates != 1 ||
		sampled.Membership.WorkerRead.CandidatePayloadBytes == 0 || sampled.Membership.WorkerRead.BoundaryMembers == nil ||
		sampled.Membership.WorkerRead.ReplicaResponseBytes == nil || *sampled.Membership.WorkerRead.ReplicaResponseBytes != 0 ||
		!slices.Equal(*sampled.Membership.WorkerRead.BoundaryMembers, []string{strconv.FormatUint(uint64(npc.Entity), 10)}) ||
		!slices.Contains(sampled.Membership.Visible, strconv.FormatUint(uint64(npc.Entity), 10)) {
		t.Fatalf("actual Gateway projection did not retain the used boundary read: %+v %v", sampled, err)
	}
	t.Log("A held boundary view served this actual player with zero foreground replica response bytes")
	t.Logf("actual Gateway sampled %d boundary contribution and %d replica candidate in %d Worker response bytes",
		sampled.Membership.WorkerRead.BoundaryContributions, sampled.Membership.WorkerRead.BoundaryCandidates,
		sampled.Membership.WorkerRead.CandidatePayloadBytes)
	waitObserverEvent("observer.created", "")
	if os.Getenv("WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER") == "1" {
		runBoundaryAttributionBrowser(c, ports[3], ports[5], ports[4], player.Entity, npc.Entity, 0, "shows the actual player's attributed boundary Ghost")
		var peerBacked gateway.JoinResponse
		if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/join", join, profile.JoinRequest{
			Name: "peer-backed-player", Position: foundation.Vec2{X: 10},
		}, &peerBacked); err != nil {
			t.Fatal(err)
		}
		waitFor(t, c.ctx, "real second projection reads outside the held boundary strip", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			if err := mesh.Call(ctx, c.client, gatewayEndpoint, "/v1/observe", peerBacked.Token, gateway.ObserveRequest{}, &frame); err != nil {
				return err
			}
			current, err := gatewayRead.PlayerObserver(ctx, c.config.World, c.config.Space, peerBacked.Entity)
			if err != nil {
				return err
			}
			member := current.Membership
			if member == nil || member.Sequence != frame.PositionSequence || member.WorkerRead == nil ||
				member.WorkerRead.ReplicaResponseBytes == nil || *member.WorkerRead.ReplicaResponseBytes == 0 {
				return fmt.Errorf("second projection did not receive a real foreground replica response: %+v", member)
			}
			return nil
		})
		runBoundaryAttributionBrowser(c, ports[3], ports[5], ports[4], player.Entity, npc.Entity, peerBacked.Entity, "compares actual Player Observer replica read costs")
		if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/leave", peerBacked.Token, mesh.Empty{}, nil); err != nil {
			t.Fatal(err)
		}
	} else if os.Getenv("WF_STUDIO_BOUNDARY_PAYLOAD_BROWSER") == "1" {
		runBoundaryAttributionBrowser(c, ports[3], ports[5], ports[4], player.Entity, npc.Entity, 0, "shows actual Worker boundary replication payload metrics")
	}
	if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/leave", player.Token, mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	waitObserverEvent("observer.closed", "explicit_release")

	var distant gateway.JoinResponse
	if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/join", join, profile.JoinRequest{
		Name: "outside-player-entry-region", Position: foundation.Vec2{X: -20},
	}, &distant); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "real boundary candidate stays outside the visible player region", func(ctx context.Context) error {
		var placed struct {
			gateway.ObserveResponse
			Exclusions json.RawMessage `json:"exclusions"`
		}
		if err := mesh.Call(ctx, c.client, gatewayEndpoint, "/v1/observe", distant.Token, gateway.ObserveRequest{}, &placed); err != nil {
			return err
		}
		if len(placed.Exclusions) != 0 {
			return errors.New("management exclusion diagnostics leaked to the player")
		}
		sample, err := gatewayRead.PlayerObserver(ctx, c.config.World, c.config.Space, distant.Entity)
		if err != nil {
			return err
		}
		if sample.Membership == nil || sample.Membership.Revision != 1 || sample.Membership.Sequence != placed.PositionSequence {
			return fmt.Errorf("actual retained membership is unavailable: %+v", sample.Membership)
		}
		read := sample.Membership.WorkerRead
		if read == nil || read.BoundaryCandidates != 1 || read.BoundaryMembers == nil || len(*read.BoundaryMembers) != 0 ||
			sample.Membership.Exclusions == nil || sample.Membership.Exclusions.OutsideEffectiveRegion != 1 ||
			sample.Membership.Exclusions.VisibilityPolicy != 0 || sample.Membership.Exclusions.EntityLimit != 0 ||
			slices.Contains(sample.Membership.Visible, strconv.FormatUint(uint64(npc.Entity), 10)) {
			return fmt.Errorf("outside-entry candidate was not filtered from precise boundary membership: %+v", read)
		}
		return nil
	})
	if os.Getenv("WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER") == "1" {
		runBoundaryAttributionBrowser(c, ports[3], ports[5], ports[4], distant.Entity, npc.Entity, 0, "reports actual candidates excluded by the Runtime")
	}
	if err := mesh.Call(c.ctx, c.client, gatewayEndpoint, "/v1/leave", distant.Token, mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	t.Log("Actual Gateway attributed the near visible NPC to its boundary Ghost; a second projection excluded the same candidate outside its entry radius")

	c.awaitCommand(c.east, moveRequest("ghost-delta", npc.Entity, 2))
	waitFor(t, c.ctx, "same background lease delivers updated projection", func(context.Context) error {
		if !sawNativeBoundaryChange(tap, firstLease, supplier, initial.Version, npc.Entity, 2, false) {
			return fmt.Errorf("supplier did not publish changed Ghost")
		}
		return nil
	})
	ghostVersion := func(event v1.Event) uint64 {
		t.Helper()
		payload := event.Payload.(map[string]any)
		version, _ := payload["viewVersion"].(string)
		value, err := strconv.ParseUint(version, 10, 64)
		if err != nil || value == 0 || event.StateVersion != 0 {
			t.Fatalf("Ghost event should expose the actual public view version: %#v", event)
		}
		return value
	}
	updated := waitGhostEvent("ghost.updated")
	awaitReplica(true, ghostVersion(updated))
	if ghostVersion(updated) <= ghostVersion(created) {
		t.Fatalf("Ghost update did not advance the public view version: %#v then %#v", created, updated)
	}
	c.awaitCommand(c.east, moveRequest("leave-boundary-strip", npc.Entity, 31))
	awaitGauge(westOps, replicasGauge, 0)
	waitFor(t, c.ctx, "same background lease removes the departed Ghost", func(context.Context) error {
		if !sawNativeBoundaryChange(tap, firstLease, supplier, initial.Version, npc.Entity, 0, true) {
			return fmt.Errorf("missing supplier removal")
		}
		return nil
	})

	removed := waitGhostEvent("ghost.removed")
	awaitReplica(false, 0)
	awaitRegionCount(0)
	if ghostVersion(removed) != ghostVersion(updated) {
		t.Fatalf("Ghost removal changed the last held public view version: %#v", removed)
	}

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

func runBoundaryAttributionBrowser(c *authorityCluster, west, east, gateway string, player, replica, peerBacked foundation.EntityID, testName string) {
	c.t.Helper()
	root, origin := startStudioBrowserWorkspaceWithOptions(c, []string{west, east}, "-gateway-management", "http://"+gateway)
	web := filepath.Join(root, "web/studio")
	args := []string{"test", "--reporter=line", "--grep", testName}
	if output := os.Getenv("WF_STUDIO_BOUNDARY_ATTRIBUTION_ARTIFACTS"); output != "" {
		caseID := strconv.FormatUint(uint64(player), 10)
		if peerBacked != 0 {
			caseID += "-comparison"
		}
		args = append(args, "--output", filepath.Join(output, caseID))
	}
	browser := exec.CommandContext(c.ctx, "node", append([]string{filepath.Join(web, "node_modules/@playwright/test/cli.js")}, args...)...)
	browser.Dir = web
	browser.Env = append(os.Environ(), "WF_STUDIO_REGIONAL_REPLICA_ORIGIN="+origin,
		"WF_STUDIO_REGIONAL_REPLICA_PLAYER="+strconv.FormatUint(uint64(player), 10),
		"WF_STUDIO_REGIONAL_REPLICA_ENTITY="+strconv.FormatUint(uint64(replica), 10),
		"WF_STUDIO_REGIONAL_REPLICA_CASE="+testName,
		"WF_STUDIO_REGIONAL_REPLICA_COMPARE="+strconv.FormatUint(uint64(peerBacked), 10))
	output, err := browser.CombinedOutput()
	if err != nil {
		c.t.Fatalf("real Chromium: %v\n%s", err, output)
	}
	c.t.Logf("real Chromium: %s", output)
}
