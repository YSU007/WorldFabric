package meshnode

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

const setupFixtureCluster = 714

type setupFixtureKV struct{ *authoritykv.Memory }

func (kv setupFixtureKV) ListIdentifiedPrefix(ctx context.Context, prefix string, limit int) (authoritykv.IdentifiedSnapshot, error) {
	rows, revision, err := kv.ListRevision(ctx, prefix)
	if len(rows) > limit {
		return authoritykv.IdentifiedSnapshot{}, authoritykv.ErrReadLimit
	}
	return authoritykv.IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: setupFixtureCluster}, err
}

func (kv setupFixtureKV) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	rows, err := kv.GetMany(ctx, keys)
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	_, revision, err := kv.ListRevision(ctx, "")
	return authoritykv.IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: setupFixtureCluster}, err
}

func TestNativeSetupSpawnPublishesCompleteGuardedBatchAcrossCells(t *testing.T) {
	store := os.Getenv("DWE_TEST_ETCD")
	if store == "" {
		t.Skip("set DWE_TEST_ETCD to isolated etcd voters")
	}
	for _, workers := range []int{2, 8} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			testSetupSpawnAcrossCells(t, strings.Split(store, ","), workers)
		})
	}
}

func testSetupSpawnAcrossCells(t *testing.T, store []string, workers int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	space, err := randomID()
	if err != nil {
		t.Fatal(err)
	}
	bounds := foundation.Bounds{Max: foundation.Vec2{X: float64(16 * workers), Y: 32}}
	config := mesh.Config{
		World: "setup-native", Space: foundation.SpaceID(space), Bounds: bounds,
		StoreEndpoints: store, Secret: "setup-native-peer", ClientToken: "setup-native-client",
		AdminToken: "setup-native-admin", ChunkSize: 16, IndexSize: 16, TickInterval: 50 * time.Millisecond,
		EventLimit: 32, HistoryLimit: 64, CacheLimit: 128, CacheMaxAge: time.Second, SimulationMode: simulation.FixedTick,
		DurableStickyOwnership: true, ScopedWorkIndex: true, RevisionedWorkIndex: true, DurableSetupSpawnBatch: true,
		StickyMotionPages: true, StickyMotionMarkerDelta: true, StickyMotionPageGuards: true, StickyMotionPageWireV2: true,
		StickyMotionLargePageGuardBatch: true, StickyMotionWidePages: true, StickyMotionRosterStamp: true,
	}
	for i := range workers {
		id := fmt.Sprintf("worker-%d", i)
		config.Assignments = append(config.Assignments, mesh.Assignment{Node: foundation.NodeID(id), Cell: foundation.CellID(id),
			Bounds: foundation.Bounds{Min: foundation.Vec2{X: float64(16 * i)}, Max: foundation.Vec2{X: float64(16 * (i + 1)), Y: 32}}})
	}
	var nodes []*Node
	var endpoints []string
	for _, assignment := range config.Assignments {
		server := httptest.NewUnstartedServer(http.NotFoundHandler())
		t.Cleanup(server.Close)
		address := "http://" + server.Listener.Addr().String()
		node, err := New(ctx, config, assignment.Node, address, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := node.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		server.Config.Handler = node.Handler()
		server.Start()
		nodes, endpoints = append(nodes, node), append(endpoints, address)
	}
	rt, err := profilemesh.New(config, endpoints, nil)
	if err != nil {
		t.Fatal(err)
	}
	const run = "native-stationary-setup"
	// Model a previously admitted player ID prefix without creating its
	// hundreds of rows. One NPC then leaves a full final batch straddling
	// two guarded cohorts with every active owner on both sides.
	const playerFloor = authority.WideMotionPageWidth - mesh.MaxSetupSpawnRows/2 - 1
	const total = playerFloor + 1 + mesh.MaxSetupSpawnRows
	cluster, err := rt.PrepareSetupSpawn(ctx, run, playerFloor, total)
	if err != nil {
		t.Fatal(err)
	}
	if floor, err := nodes[0].store.RaiseEntityIDFloor(ctx, playerFloor); err != nil || floor != playerFloor {
		t.Fatalf("could not prepare the test ID prefix: %d %v", floor, err)
	}
	specs := make([]entity.Spec, mesh.MaxSetupSpawnRows)
	for i := range specs {
		specs[i] = entity.Spec{Kind: "npc", Position: foundation.Vec2{X: float64(8 + 16*(i%workers))}}
	}
	last, firstRevision, err := rt.SpawnSetupBatch(ctx, run, cluster, playerFloor, specs[:1])
	if err != nil || last != playerFloor+1 || firstRevision <= 0 {
		t.Fatalf("initial guarded batch: %d %d %v", last, firstRevision, err)
	}
	last, sealed, err := rt.SpawnSetupBatch(ctx, run, cluster, last, specs)
	if err != nil || last != total || sealed <= firstRevision {
		t.Fatalf("full guarded batch and seal: %d %d %v", last, sealed, err)
	}
	for _, node := range nodes[:workers-1] {
		if err := node.tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	early, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = rt.WaitSetupProjection(early, run, cluster, sealed)
	stop()
	if err == nil {
		t.Fatal("barrier passed before the full roster published")
	}
	if err := nodes[workers-1].tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rt.WaitSetupProjection(ctx, run, cluster, sealed); err != nil {
		t.Fatal(err)
	}
	expected := make([][]foundation.EntityID, workers)
	expected[0] = append(expected[0], playerFloor+1)
	for i := range specs {
		owner := i % workers
		expected[owner] = append(expected[owner], foundation.EntityID(playerFloor+2+i))
	}
	for i, node := range nodes {
		frame, err := node.feed.Frame(mesh.ReplicaRequest{Bounds: bounds})
		if err != nil || len(frame.Changes) != len(expected[i]) {
			t.Fatalf("Worker %d published wrong count: %d %v", i, len(frame.Changes), err)
		}
		for j, change := range frame.Changes {
			if change.ID != expected[i][j] || change.Replica == nil ||
				change.Replica.Owner != node.member.Cell || change.Replica.Epoch != 1 {
				t.Fatalf("Worker %d published wrong ordered authority: %+v", i, change)
			}
		}
	}
	kv, err := authoritykv.NewEtcd(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(config.World, config.Space))) + "/"
	rows, _, err := kv.ListRevision(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for _, row := range rows {
		if row.Revision == sealed {
			key := strings.TrimPrefix(row.Key, prefix)
			kind, _, _ := strings.Cut(key, "/")
			counts[kind]++
		}
	}
	want := map[string]int{"next-id": 1, "setup-spawns": 2, "motion-records": mesh.MaxSetupSpawnRows,
		"work": mesh.MaxSetupSpawnRows, "work-roster-stamps": workers, "motion-base-guards": 2 * workers}
	if !reflect.DeepEqual(counts, want) {
		t.Fatalf("unexpected writes at the sealed revision: got %v, want %v", counts, want)
	}
	t.Logf("published %d entities across %d guarded Workers, seal writes at one revision: %v", 1+len(specs), workers, counts)
}

func TestSetupSpawnRequiresPeerCredentialAndConfirmedProjection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n := newTickFixtureWithPageWire(t, setupFixtureKV{authoritykv.NewMemory()}, true, true, true, true)
	n.config.World, n.config.Space = "setup-world", "setup-space"
	n.config.Secret, n.config.ClientToken, n.config.AdminToken = "fixture-peer", "fixture-client", "fixture-admin"
	n.supplierSnapshotCluster = setupFixtureCluster
	n.config.Assignments = n.topology.Load().value.Assignments
	req := mesh.SetupSpawnRequest{World: n.config.World, Space: n.config.Space, ClusterID: setupFixtureCluster, Run: "fixture-run", Specs: []entity.Spec{
		{Kind: "npc", Position: foundation.Vec2{X: 1}},
		{Kind: "npc", Position: foundation.Vec2{X: 2}},
	}}
	defaultServer := httptest.NewServer(n.Handler())
	defer defaultServer.Close()
	err := mesh.CallSetup(ctx, defaultServer.Client(), defaultServer.URL, mesh.SetupSpawnPath, n.config.Secret, n.config.AdminToken, req, nil)
	if status, ok := err.(*mesh.HTTPError); !ok || !status.MissingRoute() {
		t.Fatalf("default Worker exposed the setup route: %v", err)
	}
	n.config.DurableSetupSpawnBatch = true
	server := httptest.NewTLSServer(n.Handler())
	defer server.Close()
	err = mesh.CallSetup(ctx, mesh.NewHTTPClient(), server.URL, mesh.SetupSpawnPath, n.config.Secret, n.config.AdminToken, req, nil)
	if err == nil {
		t.Fatal("client trusted an unconfigured Worker TLS certificate")
	}
	query := mesh.SetupProjectionRequest{World: n.config.World, Space: n.config.Space, Run: req.Run}
	prepare := mesh.SetupPrepareRequest{World: n.config.World, Space: n.config.Space, Run: req.Run, Total: len(req.Specs)}
	for path, payload := range map[string]any{mesh.SetupPreparePath: prepare, mesh.SetupSpawnPath: req, mesh.SetupProjectionPath: query} {
		for _, creds := range [][2]string{{n.config.ClientToken, ""}, {n.config.Secret, ""}, {"", n.config.AdminToken}} {
			err := mesh.CallSetup(ctx, server.Client(), server.URL, path, creds[0], creds[1], payload, nil)
			if !statusIs(err, http.StatusUnauthorized, "unauthorized") {
				t.Fatalf("incomplete credentials accessed %s: %v", path, err)
			}
		}
	}
	rt, err := profilemesh.New(n.config, []string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := rt.PrepareSetupSpawn(ctx, req.Run, 0, len(req.Specs))
	if err != nil || cluster != setupFixtureCluster {
		t.Fatalf("prepare returned wrong cluster: %d %v", cluster, err)
	}
	foreign := req
	foreign.ClusterID++
	if err := mesh.CallSetup(ctx, server.Client(), server.URL, mesh.SetupSpawnPath, n.config.Secret, n.config.AdminToken, foreign, nil); !statusIs(err, http.StatusConflict, "stale_authority") {
		t.Fatalf("foreign cluster reached setup write: %v", err)
	}
	through, revision, err := rt.SpawnSetupBatch(ctx, req.Run, cluster, 0, req.Specs)
	if err != nil || through != 2 || revision <= 0 || n.setupProjectedRevision.Load() != 0 {
		t.Fatalf("invalid batch acknowledgement or early projection: %d %d %v", through, revision, err)
	}
	// A canonical write alone does not make the frame eligible for setup.
	var pending mesh.SetupProjectionResult
	if err := mesh.CallSetup(ctx, server.Client(), server.URL, mesh.SetupProjectionPath, n.config.Secret, n.config.AdminToken, query, &pending); err != nil ||
		pending.Revision != 0 || pending.SealedRevision != revision {
		t.Fatalf("unpublished rows passed the projection watermark: %+v %v", pending, err)
	}
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rt.WaitSetupProjection(ctx, req.Run, cluster, revision); err != nil {
		t.Fatalf("confirmed Tick did not release setup: %v", err)
	}
	if err := rt.WaitSetupProjection(ctx, req.Run, cluster+1, revision); err == nil {
		t.Fatal("projection watermark was accepted from another cluster")
	}
	frame, err := n.feed.Frame(mesh.ReplicaRequest{Bounds: n.config.Bounds})
	if err != nil || !frame.Reset || len(frame.Changes) != 2 ||
		frame.Changes[0].ID != 1 || frame.Changes[1].ID != 2 {
		t.Fatalf("projection watermark omitted the stationary rows: %+v %v", frame, err)
	}
}
