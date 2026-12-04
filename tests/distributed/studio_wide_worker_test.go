package distributed_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestPersistentWorkerProvidesOneWideProjectionSample(t *testing.T) {
	const population = v1.MaxWideViewport + 1
	position := func(index int) foundation.Vec2 {
		return foundation.Vec2{X: -20 + float64(index%100)/10, Y: -5 + float64(index/100)/10}
	}
	cluster, addresses := seedPersistentWideProjection(t, population, position)
	source, err := v1.NewClient("http://"+addresses[0], cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := source.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.WideViewportQuery) || caps.WorkerID != "west" {
		t.Fatalf("expected real West capability: %+v %v", caps, err)
	}
	source = source.WithInstance(caps.InstanceID)
	query := v1.Query{World: caps.WorldID, Space: caps.Spaces[0].ID, Worker: "west", Kind: "studio-wide-fixture",
		Bounds: foundation.Bounds{Min: foundation.Vec2{X: -21, Y: -6}, Max: foundation.Vec2{X: -9, Y: 6}},
		Limit:  v1.MaxWideViewport}
	snapshot, err := source.WideViewport(cluster.ctx, query)
	if err != nil || snapshot.InstanceID != caps.InstanceID || snapshot.ProjectionSequence == nil || *snapshot.ProjectionSequence == 0 ||
		snapshot.Tick != nil || snapshot.SimTimeNS != nil || snapshot.CountScope != "worker-projection" ||
		snapshot.Next != v1.MaxWideViewport || len(snapshot.Entities) != v1.MaxWideViewport ||
		snapshot.TotalEntities == nil || *snapshot.TotalEntities != population || snapshot.TopologyVersion != caps.Spaces[0].TopologyVersion {
		t.Fatalf("wrong capture of actual published projection: entities=%d scope=%q next=%d err=%v",
			len(snapshot.Entities), snapshot.CountScope, snapshot.Next, err)
	}
	for i, row := range snapshot.Entities {
		if row.ID != foundation.EntityID(i+1) || row.Position != position(i) ||
			row.AuthorityWorker != "west" || row.AuthorityCell != "west" || row.SpatialCell != "west" || row.Epoch == 0 {
			t.Fatalf("authoritative projection row %d disagrees with the fixture: %+v", i, row)
		}
	}
	query.Limit = v1.MaxPage
	if _, err := source.Snapshot(cluster.ctx, query); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("legacy view silently exceeded its budget: %v", err)
	}
	query.Bounds.Max.X = -19
	legacy, err := source.Snapshot(cluster.ctx, query)
	if err != nil || len(legacy.Entities) != v1.MaxPage || legacy.ProjectionSequence != nil {
		t.Fatalf("narrow legacy capture changed: %d rows, %v", len(legacy.Entities), err)
	}
	t.Logf("West's projection sequence %d returned %d of %d real persistent entities at topology %d",
		*snapshot.ProjectionSequence, len(snapshot.Entities), *snapshot.TotalEntities, snapshot.TopologyVersion)
}

func seedPersistentWideProjection(t *testing.T, population int, position func(int) foundation.Vec2) (*authorityCluster, []string) {
	t.Helper()
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.DurableSetupSpawnBatch, config.ReplicaSpatialIndex = true, true
		config.AdminToken = "studio-wide-worker-fixture-admin"
	})
	addresses := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("wide-projection-west", "west", cluster.store, "-management-listen", addresses[0])
	cluster.eastProcess = cluster.startWorkerAtStore("wide-projection-east", "east", cluster.store, "-management-listen", addresses[1])
	runtime, err := profilemesh.New(cluster.config, []string{cluster.west, cluster.east}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	const run = "studio-atomic-wide-worker"
	storeCluster, err := runtime.PrepareSetupSpawn(cluster.ctx, run, 0, population)
	if err != nil {
		t.Fatal(err)
	}
	var through foundation.EntityID
	var revision int64
	for first := 0; first < population; first += mesh.MaxSetupSpawnRows {
		specs := make([]entity.Spec, min(mesh.MaxSetupSpawnRows, population-first))
		for i := range specs {
			specs[i] = entity.Spec{Kind: "studio-wide-fixture", Position: position(first + i)}
		}
		through, revision, err = runtime.SpawnSetupBatch(cluster.ctx, run, storeCluster, through, specs)
		if err != nil {
			t.Fatalf("actual Runtime bulk setup after %d: %v", first, err)
		}
	}
	if through != foundation.EntityID(population) || revision <= 0 {
		t.Fatalf("real setup did not commit all entities: through=%d revision=%d", through, revision)
	}
	if err := runtime.WaitSetupProjection(cluster.ctx, run, storeCluster, revision); err != nil {
		t.Fatalf("real Worker did not publish setup projection: %v", err)
	}
	return cluster, addresses
}

func TestClusterStudioStreamsWideProjectionAcrossWorkersAndRecovers(t *testing.T) {
	const population = v1.MaxWideViewport + 1
	position := func(index int) foundation.Vec2 {
		x := -20 + float64(index%100)/10
		if index%2 == 1 {
			x += 30
		}
		return foundation.Vec2{X: x, Y: -5 + float64(index/100)/10}
	}
	fixture, addresses := seedPersistentWideProjection(t, population, position)
	var backends []v1.Backend
	for _, address := range addresses {
		client, err := v1.NewClient("http://"+address, fixture.client)
		if err != nil {
			t.Fatal(err)
		}
		backends = append(backends, client)
	}
	cluster, err := studio.NewCluster(backends)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := cluster.Capabilities(fixture.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.WideViewportQuery) {
		t.Fatalf("real cluster did not advertise wide observation: %+v %v", caps, err)
	}
	studioServer := httptest.NewServer(studio.New(fixture.ctx, cluster, nil, 250*time.Millisecond).Handler(http.NotFoundHandler()))
	defer studioServer.Close()

	query := url.Values{"world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)}, "bounds": {"-31,-31,31,31"},
		"wide": {"1"}, "motion": {"1"}}
	connect := func(instance string) (*websocket.Conn, v1.Snapshot) {
		t.Helper()
		query.Set("instance", instance)
		address := "ws" + strings.TrimPrefix(studioServer.URL, "http") + studio.Prefix + "/stream?" + query.Encode()
		socket, _, err := websocket.Dial(fixture.ctx, address, &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {studioServer.URL}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = socket.CloseNow() })
		socket.SetReadLimit(v1.MaxWidePayload)
		read, cancel := context.WithTimeout(fixture.ctx, 5*time.Second)
		defer cancel()
		var first v1.Frame
		if err := wsjson.Read(read, socket, &first); err != nil || first.Snapshot == nil || first.Sequence != 1 ||
			first.Snapshot.InstanceID != instance {
			t.Fatalf("invalid baseline for %q: type=%q, failure=%+v, read=%v", instance, first.Type, first.Failure, err)
		}
		return socket, *first.Snapshot
	}
	verify := func(snapshot v1.Snapshot) {
		t.Helper()
		if len(snapshot.Entities) != v1.MaxWideViewport || snapshot.Next != v1.MaxWideViewport ||
			snapshot.Tick != nil || snapshot.SimTimeNS != nil || snapshot.ProjectionSequence != nil || snapshot.TotalEntities != nil {
			t.Fatalf("joined capture received %d rows with cursor %d and inconsistent clock or counts", len(snapshot.Entities), snapshot.Next)
		}
		for i, row := range snapshot.Entities {
			node := "west"
			if i%2 != 0 {
				node = "east"
			}
			if row.ID != foundation.EntityID(i+1) || row.Position != position(i) || string(row.AuthorityWorker) != node ||
				string(row.AuthorityCell) != node || string(row.SpatialCell) != node || row.Epoch == 0 {
				t.Fatalf("joined projection changed source entity %d: %+v", i, row)
			}
		}
	}
	first, snapshot := connect(caps.InstanceID)
	verify(snapshot)
	query.Set("worker", "east")
	east, filtered := connect(caps.InstanceID)
	_ = east.CloseNow()
	query.Del("worker")
	if len(filtered.Entities) != 5000 || filtered.Next != 0 || filtered.ProjectionSequence == nil ||
		filtered.TotalEntities == nil || *filtered.TotalEntities != len(filtered.Entities) {
		t.Fatalf("independent Worker selection lost the actual complete projection: %d rows, count=%v", len(filtered.Entities), filtered.TotalEntities)
	}
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(fixture, addresses, "joins ten thousand published entities across two Workers")
	}

	fixture.eastProcess.stop()
	read, cancel := context.WithTimeout(fixture.ctx, 8*time.Second)
	defer cancel()
	for {
		var next v1.Frame
		if err := wsjson.Read(read, first, &next); err != nil {
			t.Fatalf("missing explicit failure on lost Worker: %v", err)
		}
		if next.Failure != nil {
			if next.Failure.Code != "unavailable" {
				t.Fatalf("wrong interruption reason: %+v", next.Failure)
			}
			break
		}
	}
	_ = first.CloseNow()
	fixture.eastProcess = fixture.startWorkerAtStore("wide-projection-east-restarted", "east", fixture.store,
		"-management-listen", addresses[1])
	restoring := time.Now()
	restore, endRestore := context.WithTimeout(fixture.ctx, 60*time.Second)
	defer endRestore()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var updated v1.Capabilities
	var lastError error
	var restoredRows int
	for {
		probe, stopProbe := context.WithTimeout(restore, 2*time.Second)
		updated, lastError = cluster.Capabilities(probe)
		if lastError == nil && updated.InstanceID != caps.InstanceID {
			var capture v1.Snapshot
			capture, lastError = cluster.WideViewport(probe, v1.Query{
				World: updated.WorldID, Space: updated.Spaces[0].ID, Bounds: fixture.config.Bounds, Limit: v1.MaxWideViewport,
			})
			restoredRows = len(capture.Entities)
		}
		stopProbe()
		if lastError == nil && restoredRows == v1.MaxWideViewport {
			break
		}
		select {
		case <-restore.Done():
			t.Fatalf("new Worker generation did not restore the wide projection: rows=%d, last result=%v", restoredRows, lastError)
		case <-ticker.C:
		}
	}
	t.Logf("restored full wide projection %.3f seconds after starting the replacement process", time.Since(restoring).Seconds())
	second, restored := connect(updated.InstanceID)
	verify(restored)
	_ = second.CloseNow()
	t.Log("two real Worker feeds returned 10000 joined entities; a loss reported unavailable and a new instance restored the complete projection")
}
