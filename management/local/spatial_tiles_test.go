package local_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestSpatialTilesCoverLargeOffsetWorld(t *testing.T) {
	checkSpatialTileWorld(t, 1_000)
}

func TestSpatialTilesCoverHundredThousandEntityWorld(t *testing.T) {
	if os.Getenv("WF_SPATIAL_TILE_MILLION") != "1" {
		t.Skip("set WF_SPATIAL_TILE_MILLION=1 for the scale comparison")
	}
	checkSpatialTileWorld(t, 100_000)
}

func TestSpatialTilesCoverMillionEntityWorld(t *testing.T) {
	if os.Getenv("WF_SPATIAL_TILE_MILLION") != "1" {
		t.Skip("set WF_SPATIAL_TILE_MILLION=1 for the full million-entity Runtime")
	}
	checkSpatialTileWorld(t, 1_000_000)
}

func checkSpatialTileWorld(t *testing.T, n int) {
	t.Helper()
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: 1e12, Y: -2e12}, Max: foundation.Vec2{X: 1e12 + 1e6, Y: -2e12 + 250_000}}
	kernel, err := world.New(world.Config{ID: "tiles", Spaces: []world.SpaceConfig{{
		ID: "overworld", Cell: "main", Bounds: bounds, SpatialTileDepth: 8,
		ChunkSize: 64, IndexSize: 16, TickInterval: time.Second, EventLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("overworld")
	const side = 16
	var reference [side * side]uint64
	type tile struct{ level, x, y int }
	active := make(map[tile]struct{})
	for i := range n {
		x, y := (i*721)%1600, (i/164+i*71)%1600
		position := foundation.Vec2{X: bounds.Min.X + float64(x)*625, Y: bounds.Min.Y + float64(y)*156.25}
		// Reference uses known sample coordinates and fixed arithmetic. It
		// does not use returned tile bounds or the Runtime's tiling algorithm.
		reference[(y/100)*side+x/100]++
		for level := 0; level <= 8; level++ {
			active[tile{level: level, x: (x << level) / 1600, y: (y << level) / 1600}] = struct{}{}
		}
		if _, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: position}); err != nil {
			t.Fatal(err)
		}
	}
	backend, err := local.New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.SpatialTilesQuery) || caps.Spaces[0].SpatialTileDepth != 8 || !slices.Contains(caps.Diagnostics, v1.ActiveSpatialTilesMetric) {
		t.Fatalf("tile capability missing %+v %v", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	metrics, err := client.Diagnostics(ctx, caps.WorldID, "overworld")
	if err != nil || !slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
		return metric.Name == v1.ActiveSpatialTilesMetric && metric.Value == strconv.Itoa(len(active)) &&
			metric.Type == "gauge" && metric.Unit == "tile" && metric.Scope == "overworld" && metric.InstanceID == caps.InstanceID
	}) {
		t.Fatalf("activity for the independently computed tile coordinates, want %d: %+v %v", len(active), metrics, err)
	}
	q := v1.TileQuery{World: caps.WorldID, Space: "overworld", Width: 1, Height: 1}
	root, err := client.SpatialTiles(ctx, q)
	if err != nil || root.LogicalCount != uint64(n) || root.WorldBounds != bounds || root.Tiles[0].Bounds != bounds {
		t.Fatalf("world overview does not cover all entities %+v %v", root, err)
	}
	q.Level, q.Width, q.Height = 4, side, side
	page, err := client.SpatialTiles(ctx, q)
	if err != nil || page.Revision != root.Revision || page.LogicalCount != root.LogicalCount {
		t.Fatalf("incoherent complete tile set %+v %v", page, err)
	}
	for i, tile := range page.Tiles {
		wantMin := foundation.Vec2{X: bounds.Min.X + 62_500*float64(i%side), Y: bounds.Min.Y + 15_625*float64(i/side)}
		if tile.LogicalCount != reference[i] || tile.Bounds.Min != wantMin {
			t.Fatalf("tile %d did not match independent reference %v", i, tile)
		}
	}
	t.Logf("verified %d Runtime entities across %d full-coverage tiles at revision %d", n, len(page.Tiles), page.Revision)
	if n >= 100_000 {
		measureSpatialTileHTTP(t, server)
	}
	if _, err := client.WithInstance("other-instance").SpatialTiles(ctx, q); err == nil {
		t.Fatal("stale instance received tile data")
	}
	if _, err := client.SpatialTiles(ctx, v1.TileQuery{World: "other-world", Space: q.Space, Width: 1, Height: 1}); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("unexpected world isolation response %v", err)
	}
	overBudget, err := http.Get(server.URL + v1.SpatialTilesPath + "?world=tiles&space=overworld&level=5&width=17&height=16")
	if err != nil {
		t.Fatal(err)
	}
	overBudget.Body.Close()
	if overBudget.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("tile budget returned status %d", overBudget.StatusCode)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := client.SpatialTiles(canceled, q); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query returned %v", err)
	}
}

func measureSpatialTileHTTP(t *testing.T, server *httptest.Server) {
	t.Helper()
	url := server.URL + v1.SpatialTilesPath + "?world=tiles&space=overworld&level=4&width=16&height=16"
	samples := make([]time.Duration, 64)
	minBytes, maxBytes := 128<<10, 0
	for i := range samples {
		start := time.Now()
		response, err := server.Client().Get(url)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := io.ReadAll(io.LimitReader(response.Body, 128<<10+1))
		response.Body.Close()
		samples[i] = time.Since(start)
		if err != nil || response.StatusCode != http.StatusOK || len(payload) > 128<<10 {
			t.Fatalf("tile response crossed measurement budget: code=%d size=%d err=%v", response.StatusCode, len(payload), err)
		}
		minBytes = min(minBytes, len(payload))
		maxBytes = max(maxBytes, len(payload))
	}
	slices.Sort(samples)
	rank := func(percent int) time.Duration { return samples[(percent*len(samples)+99)/100-1] }
	t.Logf("loopback HTTP request to body: %d samples, P50=%s, P95=%s, P99=%s, bytes=%d..%d",
		len(samples), rank(50), rank(95), rank(99), minBytes, maxBytes)
}

func TestSpatialTileKindCountsShareTheReturnedWindowRevision(t *testing.T) {
	ctx := context.Background()
	point := func(x, y float64) foundation.Vec2 { return foundation.Vec2{X: 1e12 + x, Y: -2e12 + y} }
	bounds := foundation.Bounds{Min: point(-80, -30), Max: point(80, 30)}
	kernel, err := world.New(world.Config{ID: "kind-counts", Spaces: []world.SpaceConfig{{
		ID: "overworld", Cell: "main", Bounds: bounds, SpatialTileDepth: 4, SpatialTileKinds: []string{"npc", "empty", "actor"},
		ChunkSize: 4, IndexSize: 8, TickInterval: time.Second, EventLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("overworld")
	spawn := func(kind string, x, y float64) foundation.EntityID {
		t.Helper()
		id, err := space.Spawn(ctx, entity.Spec{Kind: kind, Position: point(x, y)})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	actor := spawn("actor", -5, -4)
	spawn("npc", 5, -4)
	spawn("npc", 5, 4)
	spawn("untracked", -8, -6)
	spawn("untracked", 8, 6)
	backend, err := local.New(kernel, "kind-counts")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.SpatialTileKindCountsQuery) {
		t.Fatalf("kind counts query not advertised: %+v (%v)", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	q := v1.TileQuery{World: caps.WorldID, Space: "overworld", GroupKind: true, Width: 1, Height: 1}
	check := func(page v1.SpatialTilePage, actor, npc, other uint64) {
		t.Helper()
		want := []v1.SpatialTileKindCount{{Kind: "actor", Count: actor}, {Kind: "empty"}, {Kind: "npc", Count: npc}}
		if page.KindCounts == nil || !slices.Equal(page.KindCounts.Kinds, want) || page.KindCounts.Other != other {
			t.Fatalf("unexpected exact groups: %+v", page.KindCounts)
		}
	}
	root, err := client.SpatialTiles(ctx, q)
	if err != nil || root.LogicalCount != 5 {
		t.Fatalf("root: %+v %v", root, err)
	}
	check(root, 1, 2, 2)
	q.Level = 1
	west, err := client.SpatialTiles(ctx, q)
	if err != nil || west.Revision != root.Revision || west.Tiles[0].LogicalCount != 2 {
		t.Fatalf("southwest: %+v %v", west, err)
	}
	check(west, 1, 0, 1)
	region := v1.TileRegionQuery{World: caps.WorldID, Space: q.Space, GroupKind: true, Level: 1,
		Bounds: bounds, Limit: 1}
	first, err := client.SpatialTileRegion(ctx, region)
	if err != nil || first.Next == nil {
		t.Fatalf("first region page: %+v %v", first, err)
	}
	check(first.SpatialTilePage, 1, 0, 1)
	region.Offset, region.Topology = *first.Next, first.TopologyVersion
	second, err := client.SpatialTileRegion(ctx, region)
	if err != nil || second.Revision != first.Revision {
		t.Fatalf("second region page: %+v %v", second, err)
	}
	check(second.SpatialTilePage, 0, 1, 0)
	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: point(4, 2)}); err != nil {
		t.Fatal(err)
	}
	updated, err := client.SpatialTiles(ctx, q)
	if err != nil || updated.Revision <= west.Revision || updated.LogicalCount != 5 {
		t.Fatalf("tile change did not preserve count and advance revision: %+v %v", updated, err)
	}
	check(updated, 0, 0, 1)
	q.X, q.Y = 1, 1
	east, err := client.SpatialTiles(ctx, q)
	if err != nil || east.Revision != updated.Revision {
		t.Fatalf("northeast: %+v %v", east, err)
	}
	check(east, 1, 1, 1)
	if err := client.WatchSpatialTiles(ctx, q, func(v1.SpatialTileFrame, v1.SpatialTilePage) error {
		t.Fatal("finite grouping unexpectedly subscribed")
		return nil
	}); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("group unexpectedly supported by stream: %v", err)
	}
	invalid := q
	invalid.Kind = "actor"
	if _, err := client.SpatialTiles(ctx, invalid); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("single kind and group accepted together: %v", err)
	}
}

func TestTileMaintenanceDiagnosticsMeasureOnlyEnabledSpace(t *testing.T) {
	ctx := context.Background()
	config := world.SpaceConfig{
		ID: "measured", Cell: "main", SpatialTileDepth: 2, SpatialTileMovers: true, SpatialTileTiming: true,
		Bounds:    foundation.Bounds{Min: foundation.Vec2{X: -64, Y: -64}, Max: foundation.Vec2{X: 64, Y: 64}},
		ChunkSize: 16, IndexSize: 4, TickInterval: time.Second, EventLimit: 4,
	}
	disabled := config
	disabled.ID, disabled.Cell, disabled.SpatialTileTiming = "unmeasured", "other-cell", false
	kernel, err := world.New(world.Config{ID: "tiles", Spaces: []world.SpaceConfig{config, disabled}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space(config.ID)
	backend, err := local.New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	t.Cleanup(server.Close)
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Diagnostics, v1.SpatialTileMaintenanceNS) {
		t.Fatalf("missing capability: %+v %v", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	check := func(expectedOperations, previousElapsed uint64) uint64 {
		t.Helper()
		metrics, err := client.Diagnostics(ctx, caps.WorldID, config.ID)
		if err != nil {
			t.Fatal(err)
		}
		values := make(map[string]uint64)
		for _, metric := range metrics {
			if metric.Name != v1.SpatialTileMaintenanceNS && metric.Name != v1.SpatialTileMaintenanceMetric {
				continue
			}
			if metric.Scope != string(config.ID) || metric.Type != "counter" || metric.InstanceID != caps.InstanceID {
				t.Fatalf("incorrect metric attribution: %+v", metric)
			}
			value, err := strconv.ParseUint(metric.Value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			values[metric.Name] = value
		}
		elapsed := values[v1.SpatialTileMaintenanceNS]
		if len(values) != 2 || values[v1.SpatialTileMaintenanceMetric] != expectedOperations || elapsed < previousElapsed {
			t.Fatalf("want %d operations, elapsed >= %d: %+v", expectedOperations, previousElapsed, values)
		}
		return elapsed
	}
	check(0, 0)
	id, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: foundation.Vec2{X: -61, Y: -61}})
	if err != nil {
		t.Fatal(err)
	}
	first := check(1, 1)
	apply := func(kind entity.CommandKind, x, y float64) {
		t.Helper()
		if err := space.Apply(ctx, entity.Command{Target: id, Kind: kind, Vector: foundation.Vec2{X: x, Y: y}}); err != nil {
			t.Fatal(err)
		}
	}
	apply(entity.Move, -59, -61)
	if observed := check(1, first); observed != first {
		t.Fatal("same-leaf motion should not measure any tile work")
	}
	apply(entity.Move, 2, 2)
	apply(entity.SetVelocity, 1, 0)
	apply(entity.SetVelocity, 0, 0)
	apply(entity.Despawn, 0, 0)
	check(5, first)
	metrics, err := client.Diagnostics(ctx, caps.WorldID, disabled.ID)
	if err != nil || slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
		return metric.Name == v1.SpatialTileMaintenanceNS || metric.Name == v1.SpatialTileMaintenanceMetric
	}) {
		t.Fatalf("timing must be absent for a Space that opted out: %+v %v", metrics, err)
	}
}
