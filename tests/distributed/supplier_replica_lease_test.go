package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

const supplierLeaseGauge = "dwe_world_supplier_replica_leases"

func TestSupplierReplicaLeasesFollowNativeGatewayObservers(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) { config.CacheMaxAge = 15 * time.Millisecond })
	ports := authorityAddresses(t, 3)
	westOps, eastOps, gatewayAddress := "http://"+ports[0], "http://"+ports[1], "http://"+ports[2]
	tap := startSupplierReplicaTap(t, c.east, c.config.Secret)
	c.eastProcess.stop()
	c.eastProcess = startService(t, c.work, "east-supplier-replica-leases", c.world,
		"-mesh", c.configPath, "-node", "east", "-listen", strings.TrimPrefix(c.east, "http://"),
		"-advertise", tap.endpoint, "-store", c.store, "-ops-listen", ports[1])
	waitHealthy(t, c.ctx, "east supplier", c.client, c.east, c.eastProcess)
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-requester-replica-leases", "west", c.store, "-ops-listen", ports[0])
	const credential = "supplier-lease-gateway-fixture"
	process := startService(t, c.work, "gateway-supplier-replica-leases", buildGateway(t, c), "-listen", ports[2],
		"-mesh", c.configPath, "-worlds", c.west, "-join-token", credential, "-retain-remote-regions")
	waitHealthy(t, c.ctx, "gateway", c.client, gatewayAddress, process)

	npc := c.spawn(c.east, mmo.KindNPC, 1)
	_, store := failoverStore(t, c.config, []string{c.store})
	supplier := mesh.Identity{Node: npc.Node, Incarnation: npc.Incarnation}
	west, err := store.Member(c.ctx, "west")
	if err != nil {
		t.Fatal(err)
	}
	requester := mesh.Identity{Node: west.Node, Incarnation: west.Incarnation}
	// A normal query sees the same remote NPC through the stateless path.
	c.awaitView(c.west, authorityRegion(1), npc.Entity, 1, "", "")
	if anonymous, leased := tap.readCounts(); anonymous == 0 || leased != 0 {
		t.Fatalf("anonymous query used the wrong recorded wire path: anonymous=%d leased=%d", anonymous, leased)
	}
	join := func(name string) gateway.JoinResponse {
		t.Helper()
		var player gateway.JoinResponse
		if err := mesh.Call(c.ctx, c.client, gatewayAddress, "/v1/join", credential,
			profile.JoinRequest{Name: name, Position: foundation.Vec2{X: -1}}, &player); err != nil {
			t.Fatal(err)
		}
		return player
	}
	leave := func(player gateway.JoinResponse) {
		t.Helper()
		if err := mesh.Call(c.ctx, c.client, gatewayAddress, "/v1/leave", player.Token, mesh.Empty{}, nil); err != nil {
			t.Fatal(err)
		}
	}
	observe := func(player gateway.JoinResponse, x float64) {
		t.Helper()
		waitFor(t, c.ctx, "remote NPC arrives at the gateway from the supplier", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			if err := mesh.Call(ctx, c.client, gatewayAddress, "/v1/observe", player.Token, gateway.ObserveRequest{}, &frame); err != nil {
				return err
			}
			for _, item := range frame.Positions {
				if item.Entity == npc.Entity && item.Position.X == x {
					return nil
				}
			}
			return fmt.Errorf("NPC %d at x=%g not present in frame with %d positions", npc.Entity, x, len(frame.Positions))
		})
	}
	assertCounts := func(regions, refs, active int) {
		t.Helper()
		waitFor(t, c.ctx, "requester and supplier regional lease metrics", func(ctx context.Context) error {
			gotRegions, err := replicaLeaseGauge(ctx, c.client, westOps, "dwe_world_retained_regions")
			if err != nil {
				return err
			}
			gotRefs, err := replicaLeaseGauge(ctx, c.client, westOps, "dwe_world_retained_observer_refs")
			if err != nil {
				return err
			}
			gotActive, err := replicaLeaseGauge(ctx, c.client, eastOps, supplierLeaseGauge)
			if err != nil {
				return err
			}
			if gotRegions != regions || gotRefs != refs || gotActive != active {
				return fmt.Errorf("requester regions/refs=%d/%d supplier=%d, want %d/%d supplier=%d", gotRegions, gotRefs, gotActive, regions, refs, active)
			}
			return nil
		})
		t.Logf("requester regions/references %d/%d, supplier active leases %d", regions, refs, active)
	}
	first, second := join("first"), join("second")
	observe(first, 1)
	observe(second, 1)
	assertCounts(1, 2, 1)
	firstLease := tap.onlyLeaseForNPC(t, npc, requester, supplier, 1)
	leave(first)
	assertCounts(1, 1, 1)
	if tap.hasReleased(firstLease) {
		t.Fatal("the first observer released the shared supplier hold")
	}
	c.awaitCommand(c.east, moveRequest("supplier-replica-npc-moves", npc.Entity, 2))
	observe(second, 2)
	if id := tap.onlyLeaseForNPC(t, npc, requester, supplier, 2); id != firstLease {
		t.Fatalf("updating the NPC replaced a live lease: %q vs %q", id, firstLease)
	}
	leave(second)
	assertCounts(0, 0, 0)
	if !tap.hasReleased(firstLease) {
		t.Fatal("the supplier count fell without witnessing a successful explicit release")
	}

	orphan := join("requester-will-crash")
	observe(orphan, 2)
	assertCounts(1, 1, 1)
	latest := tap.lastLeaseForNPC(t, npc, requester, supplier, 2)
	if latest == firstLease {
		t.Fatal("a new observer reused the released supplier lease ID")
	}
	if err := c.westProcess.command.Process.Kill(); err != nil {
		t.Fatalf("kill the requester with a live supplier lease: %v", err)
	}
	<-c.westProcess.done
	if got, err := replicaLeaseGauge(c.ctx, c.client, eastOps, supplierLeaseGauge); err != nil || got != 1 {
		t.Fatalf("supplier did not retain the orphan immediately after requester's crash: %d, %v", got, err)
	}
	// The fixture uses permanent member rows. The crashed requester's exact
	// incarnation remains current in etcd during expiry, so there is no
	// replacement or topology event driving release.
	deadline, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	expired, err := waitForSupplierReplicaExpiry(deadline, c.client, eastOps)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CheckMember(c.ctx, requester); err != nil || tap.releaseAttempted(latest) {
		t.Fatalf("orphaned lease was not reclaimed through expiry alone: member=%v release attempted=%v", err, tap.releaseAttempted(latest))
	}
	t.Logf("supplier orphan expired %s after polling began, without a release request", expired)
}

type leasedWireReply struct {
	lease mesh.ReplicaLeaseScope
	frame mesh.ReplicaFrame
}

type supplierReplicaTap struct {
	endpoint        string
	mu              sync.Mutex
	anonymous       int
	leased          []leasedWireReply
	releaseAttempts []string
	releases        []string
}

func startSupplierReplicaTap(t *testing.T, endpoint, secret string) *supplierReplicaTap {
	t.Helper()
	upstream, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	tap := &supplierReplicaTap{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != mesh.LeasedReplicaPath && r.URL.Path != mesh.ReleaseReplicaLeasePath && r.URL.Path != "/internal/v1/replica" {
			proxy.ServeHTTP(w, r)
			return
		}
		if !mesh.Authorized(r, secret) {
			t.Errorf("replica request to %s was not authenticated as a peer", r.URL.Path)
		}
		var lease mesh.ReplicaLeaseScope
		if r.URL.Path != "/internal/v1/replica" {
			body, err := readMotionRelayBody(r, 2<<20)
			if err != nil || json.Unmarshal(body, &lease) != nil || !lease.Valid() {
				http.Error(w, "invalid lease scope at fixture relay", http.StatusBadRequest)
				return
			}
		}
		if r.URL.Path == mesh.ReleaseReplicaLeasePath {
			tap.mu.Lock()
			tap.releaseAttempts = append(tap.releaseAttempts, lease.LeaseID)
			tap.mu.Unlock()
		}
		response := httptest.NewRecorder()
		proxy.ServeHTTP(response, r)
		if response.Code == http.StatusOK {
			tap.mu.Lock()
			switch r.URL.Path {
			case "/internal/v1/replica":
				tap.anonymous++
			case mesh.LeasedReplicaPath:
				var frame mesh.ReplicaFrame
				if err := json.Unmarshal(response.Body.Bytes(), &frame); err != nil {
					t.Errorf("leased replica response could not be decoded: %v", err)
				} else {
					tap.leased = append(tap.leased, leasedWireReply{lease: lease, frame: frame})
				}
			case mesh.ReleaseReplicaLeasePath:
				tap.releases = append(tap.releases, lease.LeaseID)
			}
			tap.mu.Unlock()
		}
		maps.Copy(w.Header(), response.Header())
		w.WriteHeader(response.Code)
		_, _ = w.Write(response.Body.Bytes())
	}))
	tap.endpoint = server.URL
	t.Cleanup(server.Close)
	return tap
}

func (tap *supplierReplicaTap) readCounts() (anonymous, leased int) {
	tap.mu.Lock()
	defer tap.mu.Unlock()
	return tap.anonymous, len(tap.leased)
}

func (tap *supplierReplicaTap) hasReleased(leaseID string) bool {
	tap.mu.Lock()
	defer tap.mu.Unlock()
	return slices.Contains(tap.releases, leaseID)
}

func (tap *supplierReplicaTap) releaseAttempted(leaseID string) bool {
	tap.mu.Lock()
	defer tap.mu.Unlock()
	return slices.Contains(tap.releaseAttempts, leaseID)
}

func (tap *supplierReplicaTap) lastLeaseForNPC(t *testing.T, npc mesh.Authority, requester, supplier mesh.Identity, x float64) string {
	t.Helper()
	tap.mu.Lock()
	defer tap.mu.Unlock()
	for i := len(tap.leased) - 1; i >= 0; i-- {
		reply := tap.leased[i]
		if reply.lease.Requester != requester || reply.lease.Supplier != supplier || reply.frame.Generation != supplier.Incarnation {
			t.Fatalf("lease did not bind the real requester and producer incarnations: %+v", reply)
		}
		for _, change := range reply.frame.Changes {
			r := change.Replica
			if change.ID == npc.Entity && r != nil && r.Owner == npc.Cell && r.Epoch == npc.Epoch && r.View.Position.X == x {
				return reply.lease.LeaseID
			}
		}
	}
	t.Fatalf("real supplier never delivered the actual NPC in a successful leased response (x=%g, replies=%d)", x, len(tap.leased))
	return ""
}

func (tap *supplierReplicaTap) onlyLeaseForNPC(t *testing.T, npc mesh.Authority, requester, supplier mesh.Identity, x float64) string {
	t.Helper()
	id := tap.lastLeaseForNPC(t, npc, requester, supplier, x)
	tap.mu.Lock()
	defer tap.mu.Unlock()
	for _, reply := range tap.leased {
		if reply.lease.LeaseID != id {
			t.Fatalf("same-region observers used separate supplier leases: %q and %q", id, reply.lease.LeaseID)
		}
	}
	return id
}

func replicaLeaseGauge(ctx context.Context, client *http.Client, endpoint, metric string) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return 0, err
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics returned %s", response.Status)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(body), "\n") {
		if value, found := strings.CutPrefix(line, metric+" "); found {
			return strconv.Atoi(value)
		}
	}
	return 0, fmt.Errorf("missing metric %s on %s", metric, endpoint)
}

func waitForSupplierReplicaExpiry(ctx context.Context, client *http.Client, endpoint string) (time.Duration, error) {
	started := time.Now()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		active, err := replicaLeaseGauge(ctx, client, endpoint, supplierLeaseGauge)
		if err == nil && active == 0 {
			return time.Since(started), nil
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("supplier did not expire the orphaned lease: active=%d, scrape=%v, context=%w", active, err, ctx.Err())
		case <-ticker.C:
		}
	}
}
