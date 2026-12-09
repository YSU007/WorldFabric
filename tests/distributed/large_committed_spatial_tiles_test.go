package distributed_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestLargeCommittedSpatialTilesCoverPersistentSpace(t *testing.T) {
	configured := os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_ENTITIES")
	if configured == "" {
		t.Skip("opt-in persistent setup benchmark, set WF_STUDIO_DURABLE_AGGREGATE_ENTITIES")
	}
	total, err := strconv.Atoi(configured)
	if err != nil || (total != 1_000 && total != 10_000 && total != 100_000 && total != 1_000_000) {
		t.Fatal("WF_STUDIO_DURABLE_AGGREGATE_ENTITIES must be 1000, 10000, 100000 or 1000000")
	}

	browserRoot := ""
	if os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_BROWSER") == "1" {
		browserRoot, err = filepath.Abs("../..")
		if err != nil {
			t.Fatal(err)
		}
		cli := filepath.Join(browserRoot, "web/studio/node_modules/@playwright/test/cli.js")
		if _, err := os.Stat(cli); err != nil {
			t.Fatalf("install Studio browser dependencies before provisioning the large Space: %v", err)
		}
	}

	const columns, rows = 16, 16
	const xHalf, yHalf = 512_000, 256_000
	worldBounds := foundation.Bounds{Min: foundation.Vec2{X: -xHalf, Y: -yHalf}, Max: foundation.Vec2{X: xHalf, Y: yHalf}}
	cluster := startTimedAuthorityCluster(t, nil, 35*time.Minute, []string{"--quota-backend-bytes", "8589934592"}, func(cfg *mesh.Config) {
		cfg.Bounds, cfg.ChunkSize, cfg.IndexSize = worldBounds, 2048, 2048
		cfg.Assignments[0].Bounds = foundation.Bounds{Min: worldBounds.Min, Max: foundation.Vec2{Y: yHalf}}
		cfg.Assignments[1].Bounds = foundation.Bounds{Min: foundation.Vec2{Y: -yHalf}, Max: worldBounds.Max}
		cfg.AdminToken = "dedicated-loopback-persistent-setup-fixture"
		cfg.DurableStickyOwnership = true
		cfg.DurableSetupSpawnBatch = true
		cfg.DurableSparseProjection = true
		cfg.RevisionedWorkIndex, cfg.ScopedWorkIndex = true, true
		cfg.EtcdNativeKV = true
		if os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_COMPACT") == "1" {
			cfg.StickyMotionPages, cfg.StickyMotionMarkerDelta, cfg.StickyMotionBaseHints = true, true, true
			cfg.StickyMotionPageGuards, cfg.StickyMotionPageWireV2, cfg.StickyMotionLargePageGuardBatch = true, true, true
			cfg.StickyMotionWidePages, cfg.StickyMotionRosterStamp, cfg.StickyMotionShardedColdRoster = true, true, true
			cfg.StickyMotionGuardReuse, cfg.StickyMotionScalarColdInventory = true, true
			cfg.StickyMotionStampedColdReuse, cfg.StickyMotionStampedScopeReuse = true, true
			cfg.ReplicaSpatialIndex = true
		}
		// The sustained detailed viewport must use the real bounded spatial index.
		cfg.ReplicaSpatialIndex = cfg.ReplicaSpatialIndex || os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS") != ""
		cfg.SpatialTileDepth = 4
		cfg.CommittedSpatialTileKinds = []string{"durable-aggregate-fixture"}
	})

	ports := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("large-tiles-west", "west", cluster.store,
		"-management-listen", ports[0], "-management-committed-tiles")
	cluster.eastProcess = cluster.startWorkerAtStore("large-tiles-east", "east", cluster.store,
		"-management-listen", ports[1], "-management-committed-tiles")

	setupStarted := time.Now()
	const run = "durable-aggregate-space"
	prepare := mesh.SetupPrepareRequest{World: cluster.config.World, Space: cluster.config.Space, Run: run, Total: total}
	var prepared mesh.SetupPrepareResult
	if err := mesh.CallSetup(cluster.ctx, cluster.client, cluster.west, mesh.SetupPreparePath, cluster.config.Secret,
		cluster.config.AdminToken, prepare, &prepared); err != nil || prepared.ClusterID == 0 {
		t.Fatalf("prepare real two-Worker persistent setup: %+v %v", prepared, err)
	}

	var expected [rows][columns]uint64
	var expectedWest uint64
	var revision int64
	for after := 0; after < total; {
		specs := make([]entity.Spec, min(mesh.MaxSetupSpawnRows, total-after))
		for offset := range specs {
			index := after + offset
			x, y := (index*7)%columns, (index/columns*5+index)%rows
			position := foundation.Vec2{
				X: -xHalf + (float64(x)+0.5)*(2*xHalf/columns),
				Y: -yHalf + (float64(y)+0.5)*(2*yHalf/rows),
			}
			specs[offset] = entity.Spec{Kind: "durable-aggregate-fixture", Position: position}
			expected[y][x]++
			if position.X < 0 {
				expectedWest++
			}
		}
		request := mesh.SetupSpawnRequest{World: prepare.World, Space: prepare.Space, Run: run,
			ClusterID: prepared.ClusterID, After: foundation.EntityID(after), Specs: specs}
		var stored mesh.SetupSpawnResult
		err := mesh.CallSetup(cluster.ctx, cluster.client, cluster.west, mesh.SetupSpawnPath, cluster.config.Secret,
			cluster.config.AdminToken, request, &stored)
		if through := after + len(specs); err != nil || stored.Through != foundation.EntityID(through) || stored.Revision <= revision {
			t.Fatalf("persistent ordered spawn after %d: %+v %v", after, stored, err)
		}
		if after/100_000 != int(stored.Through)/100_000 {
			t.Logf("acknowledged %d entities at persistent revision %d after %s", stored.Through, stored.Revision, time.Since(setupStarted))
		}
		after, revision = int(stored.Through), stored.Revision
	}
	setupElapsed := time.Since(setupStarted)
	var projectionElapsed time.Duration
	const acceptanceDeadline = 12 * time.Second
	diagnosticDeadline := acceptanceDeadline
	if os.Getenv("WF_STUDIO_DURABLE_PROJECTION_READY") == "1" {
		diagnosticDeadline = 45 * time.Second
		projectionStarted := time.Now()
		awaitLargeTileWorkerProjections(t, cluster, prepare, prepared.ClusterID, revision)
		projectionElapsed = time.Since(projectionStarted)
		t.Logf("both actual Worker projections reached sealed revision %d in %s", revision, projectionElapsed)
	}

	west, east := committedTileClient(t, cluster, ports[0]), committedTileClient(t, cluster, ports[1])
	backend, err := studio.NewCluster([]v1.Backend{west, east})
	if err != nil {
		t.Fatal(err)
	}
	if caps, err := backend.Capabilities(cluster.ctx); err != nil ||
		!slices.Contains(caps.Queries, v1.CommittedSpatialTilesQuery) ||
		!slices.Contains(caps.Queries, v1.SpatialAuthorityCountsQuery) {
		t.Fatalf("discover actual spatial aggregate: %+v %v", caps, err)
	}

	if os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_COMPACT") == "1" {
		window := foundation.Bounds{Min: foundation.Vec2{X: -480001, Y: -240001}, Max: foundation.Vec2{X: -479999, Y: -239999}}
		snapshot, readErr := west.Snapshot(cluster.ctx, v1.Query{World: prepare.World, Space: prepare.Space, Bounds: window, Limit: v1.MaxPage})
		var projectionTotal int
		if snapshot.TotalEntities != nil {
			projectionTotal = *snapshot.TotalEntities
		}
		if readErr != nil || uint64(len(snapshot.Entities)) != expected[0][0] {
			t.Errorf("compact projection bounded snapshot expected %d, got %d, projection total %d, error %v", expected[0][0], len(snapshot.Entities), projectionTotal, readErr)
		} else {
			t.Logf("compact projection verified %d entities in the reference viewport, %d in the West Worker publication", len(snapshot.Entities), projectionTotal)
		}
	}
	query := v1.TileQuery{World: prepare.World, Space: prepare.Space, Level: 4, Width: columns, Height: rows,
		Committed: true, GroupAuthority: true}
	var page v1.SpatialTilePage
	queryStarted := time.Now()
	firstResult := time.NewTimer(acceptanceDeadline)
	defer firstResult.Stop()
	observe, finishObservation := context.WithTimeout(cluster.ctx, diagnosticDeadline)
	defer finishObservation()
	var observedDeadline bool
	for {
		page, err = backend.SpatialTiles(observe, query)
		if err == nil && page.Revision >= uint64(revision) && page.LogicalCount == uint64(total) {
			if !observedDeadline && time.Since(queryStarted) > acceptanceDeadline {
				t.Errorf("complete tile publication missed the original 12-second deadline: %s", time.Since(queryStarted))
			}
			break
		}
		select {
		case <-firstResult.C:
			observedDeadline = true
			t.Errorf("complete tile publication missed the original 12-second deadline: last revision=%d count=%d error=%v",
				page.Revision, page.LogicalCount, err)
		case <-observe.Done():
			t.Fatalf("no complete publication in the extended diagnostic observation: revision=%d count=%d error=%v",
				page.Revision, page.LogicalCount, err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	queryElapsed := time.Since(queryStarted)
	if page.Coverage != v1.TileCoverageComplete || page.Consistency != v1.TileConsistencyCommitted ||
		page.WorldBounds != worldBounds || page.StorageCluster != prepared.ClusterID || len(page.Tiles) != columns*rows ||
		!page.Matches(query, "") || len(page.MissingWorkers) != 0 {
		t.Fatalf("invalid complete durable coverage: coverage=%s consistency=%s bounds=%+v cluster=%d tiles=%d missing=%v",
			page.Coverage, page.Consistency, page.WorldBounds, page.StorageCluster, len(page.Tiles), page.MissingWorkers)
	}
	wantAuthorities := []v1.SpatialAuthorityCount{{NodeID: "east", Count: uint64(total) - expectedWest}, {NodeID: "west", Count: expectedWest}}
	if !slices.Equal(page.AuthorityCounts, wantAuthorities) {
		t.Fatalf("authority counts=%+v, expected %+v", page.AuthorityCounts, wantAuthorities)
	}
	var counted uint64
	var seen [rows][columns]bool
	for _, tile := range page.Tiles {
		if tile.X >= columns || tile.Y >= rows || seen[tile.Y][tile.X] || tile.LogicalCount != expected[tile.Y][tile.X] {
			t.Fatalf("tile has unexpected coordinate, duplication or count: %+v", tile)
		}
		seen[tile.Y][tile.X] = true
		counted += tile.LogicalCount
	}
	if counted != uint64(total) {
		t.Fatalf("independent sum of %d tiles: %d, want %d", len(page.Tiles), counted, total)
	}
	payload, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("scope %s/%s, %dx%d world, two persistent Workers, revision %d, %d entities and %d tiles (%d JSON bytes); spawn=%s, Worker projection wait=%s, cold query=%s",
		page.WorldID, page.SpaceID, 2*xHalf, 2*yHalf, page.Revision, page.LogicalCount, len(page.Tiles), len(payload),
		setupElapsed, projectionElapsed, queryElapsed)
	if browserRoot != "" {
		runLargeCommittedTilesBrowser(t, cluster, ports, browserRoot, total, page)
	}
}

func awaitLargeTileWorkerProjections(t *testing.T, cluster *authorityCluster, prepare mesh.SetupPrepareRequest, storage uint64, sealed int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(cluster.ctx, 90*time.Second)
	defer cancel()
	request := mesh.SetupProjectionRequest{World: prepare.World, Space: prepare.Space, Run: prepare.Run}
	var latest [2]mesh.SetupProjectionResult
	for {
		ready := true
		for i, endpoint := range []string{cluster.west, cluster.east} {
			var progress mesh.SetupProjectionResult
			err := mesh.CallSetup(ctx, cluster.client, endpoint, mesh.SetupProjectionPath, cluster.config.Secret, cluster.config.AdminToken, request, &progress)
			if err != nil {
				ready = false
				continue
			}
			assignment := cluster.config.Assignments[i]
			if progress.Node != assignment.Node || progress.Cell != assignment.Cell || progress.ClusterID != storage || progress.SealedRevision != sealed {
				t.Fatalf("Worker setup projection returned incompatible scope: %+v", progress)
			}
			latest[i] = progress
			ready = ready && progress.Revision >= sealed
		}
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("setup projections did not reach revision %d: %+v: %v", sealed, latest, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func runLargeCommittedTilesBrowser(t *testing.T, cluster *authorityCluster, management []string, root string, total int, page v1.SpatialTilePage) {
	t.Helper()
	origin := startCommittedTilesStudio(t, cluster, management, root)
	grep := "observes the entire committed large Space"
	if os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS") != "" {
		grep = "observes the entire committed large Space|samples sustained observation in two browsers"
	}
	args := []string{"--prefix", "web/studio", "run", "e2e", "--", "--grep", grep, "--workers", "1"}
	if output := os.Getenv("WF_STUDIO_DURABLE_AGGREGATE_ARTIFACTS"); output != "" {
		args = append(args, "--output", output)
	}
	browser := exec.CommandContext(cluster.ctx, "npm", args...)
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_COMMITTED_TILES_ORIGIN="+origin,
		"WF_STUDIO_COMMITTED_TILES_LARGE="+strconv.Itoa(total),
		"WF_STUDIO_COMMITTED_TILES_STORAGE="+strconv.FormatUint(page.StorageCluster, 10),
		"WF_STUDIO_COMMITTED_TILES_WEST=http://"+management[0],
		"WF_STUDIO_COMMITTED_TILES_EAST=http://"+management[1],
		"WF_STUDIO_COMMITTED_TILES_MIN_REVISION="+strconv.FormatUint(page.Revision, 10))
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("large committed tile browser: %v %s", err, output)
	} else {
		t.Logf("large committed tile browser: %s", output)
	}
}
