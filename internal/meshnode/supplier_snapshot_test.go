package meshnode

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSupplierSnapshotExceedsAggregateBudget(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("set DWE_TEST_ETCD to isolated etcd voters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	space, err := randomID()
	if err != nil {
		t.Fatal(err)
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -20, Y: -10}, Max: foundation.Vec2{X: 20, Y: 10}}
	config := mesh.Config{
		World: "snapshot-test", Space: foundation.SpaceID(space), Bounds: bounds,
		Assignments: []mesh.Assignment{
			{Cell: "a", Node: "a", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 10}}},
			{Cell: "b", Node: "b", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -10}, Max: bounds.Max}},
		},
		StoreEndpoints: strings.Split(endpoint, ","), DurableStickyOwnership: true, ReplicaSupplierSnapshot: true,
		Secret: "snapshot-internal", ClientToken: "snapshot-client", ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 32, HistoryLimit: 64, CacheLimit: 128, CacheMaxAge: time.Minute,
	}
	start := func(id foundation.NodeID) *Node {
		server := httptest.NewUnstartedServer(http.NotFoundHandler())
		t.Cleanup(server.Close)
		node, err := New(ctx, config, id, "http://"+server.Listener.Addr().String(), "", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := node.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		top, err := node.currentTopology(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := node.hydrateTopology(ctx, top); err != nil {
			t.Fatal(err)
		}
		server.Config.Handler = node.Handler()
		server.Start()
		return node
	}
	left, right := start("a"), start("b")

	var manifest mesh.SupplierSnapshot
	request := mesh.SupplierSnapshotRequest{World: config.World, Space: config.Space, Bounds: bounds}
	if err := mesh.Call(ctx, left.http, left.member.Endpoint, mesh.SupplierSnapshotPath, config.ClientToken, request, nil); !statusIs(err, http.StatusUnauthorized, "unauthorized") {
		t.Fatalf("public client discovered supplier identities: %v", err)
	}
	if err := mesh.Call(ctx, left.http, left.member.Endpoint, mesh.SupplierSnapshotPath, config.Secret, request, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.ClusterID == 0 || len(manifest.Suppliers) != 2 || manifest.Suppliers[0].Member != left.member || manifest.Suppliers[1].Member != right.member {
		t.Fatalf("unexpected initial manifest %+v", manifest)
	}
	fence := mesh.SupplierSnapshotFence{
		World: config.World, Space: config.Space, ClusterID: manifest.ClusterID,
		TopologyRevision: manifest.TopologyRevision, MemberRevision: manifest.Suppliers[0].Revision,
	}
	wrongCluster, wrongTopology, wrongMember, wrongWorld := fence, fence, fence, fence
	wrongCluster.ClusterID ^= 1
	if wrongCluster.ClusterID == 0 {
		wrongCluster.ClusterID = 2
	}
	wrongTopology.TopologyRevision++
	wrongMember.MemberRevision++
	wrongWorld.World += "-different"
	for _, different := range []mesh.SupplierSnapshotFence{wrongCluster, wrongTopology, wrongMember, wrongWorld} {
		req := mesh.ReplicaPageRequest{ReplicaRequest: mesh.ReplicaRequest{Bounds: bounds, TopologyVersion: manifest.TopologyVersion},
			SupplierFence: &different}
		if err := mesh.Call(ctx, left.http, left.member.Endpoint, mesh.ReplicaPagePath, config.Secret, req, nil); !statusIs(err, http.StatusConflict, "page_stale") {
			t.Fatalf("different lineage or revision served a snapshot: %+v: %v", different, err)
		}
	}

	// Seed only published replica state to isolate transport and retain the
	// exact limits. All centers are in Cell a, including the sticky b rows.
	const perSupplier = 400
	const firstID foundation.EntityID = 1<<53 + 1
	position := foundation.Vec2{X: -3}
	payload := bytes.Repeat([]byte("y"), entity.MaxComponentBytes)
	for i, node := range []*Node{left, right} {
		rows := make([]ghost.Replica, 0, perSupplier+1)
		for j := range perSupplier {
			rows = append(rows, ghost.Replica{Owner: node.member.Cell, Epoch: 2, View: entity.View{
				ID: firstID + foundation.EntityID(i*perSupplier+j), Kind: "npc", Version: 5, Position: position,
				Components: map[string][]byte{"payload": payload},
			}})
		}
		if i == 0 {
			rows = append(rows, ghost.Replica{Owner: node.member.Cell, Epoch: 1, View: entity.View{
				ID: firstID + perSupplier, Kind: "stale", Version: 11, Position: position,
			}})
		}
		node.projection.Store(&publishedProjection{replicas: rows})
		if err := node.feed.Publish(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := mesh.Call(ctx, left.http, left.member.Endpoint, mesh.QueryPagePath, config.ClientToken,
		mesh.QueryPageRequest{Bounds: bounds}, nil); !statusIs(err, http.StatusServiceUnavailable, "observation_limit") {
		t.Fatalf("legacy aggregate did not reject the oversized snapshot: %v", err)
	}
	runtime, err := profilemesh.New(config, []string{left.member.Endpoint, right.member.Endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	region, err := interest.Rectangle(bounds)
	if err != nil {
		t.Fatal(err)
	}
	before := []uint64{left.load.wireBytes.Load(), right.load.wireBytes.Load()}
	views, err := runtime.QuerySnapshot(ctx, region)
	if err != nil || len(views) != perSupplier*2 || runtime.SupplierSnapshots() != 1 {
		t.Fatalf("snapshot had %d entities (%d supplier snapshots): %v", len(views), runtime.SupplierSnapshots(), err)
	}
	for i, view := range views {
		if view.ID != firstID+foundation.EntityID(i) || view.Kind != "npc" || view.Version != 5 || view.Position != position ||
			!bytes.Equal(view.Components["payload"], payload) {
			t.Fatalf("bad row %d, ID %d, kind %q, version %d", i, view.ID, view.Kind, view.Version)
		}
	}
	var transferred []uint64
	for i, node := range []*Node{left, right} {
		transferred = append(transferred, node.load.wireBytes.Load()-before[i])
		node.pages.mu.Lock()
		retained := len(node.pages.retained)
		node.pages.mu.Unlock()
		if retained != 0 {
			t.Fatalf("supplier %s still retains %d cursors", node.member.Node, retained)
		}
	}
	if slices.Max(transferred) >= mesh.MaxObservationBytes || transferred[0]+transferred[1] <= mesh.MaxObservationBytes {
		t.Fatalf("did not cross only the aggregate budget: %v", transferred)
	}
	t.Logf("reassembled %d public views from %d and %d actual supplier wire bytes", len(views), transferred[0], transferred[1])
}
