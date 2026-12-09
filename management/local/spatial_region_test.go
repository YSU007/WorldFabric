package local_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestSpatialTileRegionPagesCoverExactLargeCoordinateTiles(t *testing.T) {
	ctx := context.Background()
	origin := foundation.Vec2{X: 1e12, Y: -2e12}
	point := func(x, y float64) foundation.Vec2 { return foundation.Vec2{X: origin.X + x, Y: origin.Y + y} }
	bounds := foundation.Bounds{Min: origin, Max: point(1600, 800)}
	kernel, err := world.New(world.Config{ID: "tile-region", Spaces: []world.SpaceConfig{{
		ID: "overworld", Cell: "main", Bounds: bounds, SpatialTileDepth: 8,
		ChunkSize: 64, IndexSize: 16, TickInterval: time.Second, EventLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("overworld")
	for y := range 16 {
		for x := range 16 {
			for range 1 + (x+y)%3 {
				_, err = space.Spawn(ctx, entity.Spec{Kind: "actor", Position: point(float64(100*x+50), float64(50*y+25))})
				if err != nil {
					t.Fatal(err)
				}
			}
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
	capabilities, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(capabilities.Queries, v1.SpatialTileRegionQuery) || !slices.Contains(capabilities.Queries, v1.SpatialTileZoomQuery) {
		t.Fatalf("region capability unavailable: %+v %v", capabilities, err)
	}
	client = client.WithInstance(capabilities.InstanceID)
	base := v1.TileRegionQuery{World: "tile-region", Space: "overworld", Level: 4,
		Bounds: foundation.Bounds{Min: point(240, 65), Max: point(800, 350)}}
	for _, limit := range []uint16{3, 17} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			query := base
			query.Limit = limit
			tiles, pages, count := 0, 0, uint64(0)
			var revision uint64
			for {
				page, err := client.SpatialTileRegion(ctx, query)
				if err != nil {
					t.Fatal(err)
				}
				if page.RegionBounds != query.Bounds || page.Offset != uint32(tiles) ||
					len(page.Tiles) == 0 || len(page.Tiles) > int(limit) {
					t.Fatalf("unexpected page scope: %+v", page)
				}
				if revision == 0 {
					revision = page.Revision
				}
				count += checkRegionTiles(t, page, tiles)
				tiles += len(page.Tiles)
				pages++
				if page.Revision != revision || page.LogicalCount < count {
					t.Fatalf("incoherent static traversal at %d: %+v", tiles, page)
				}
				if page.Next == nil {
					break
				}
				if *page.Next != uint32(tiles) || tiles >= 49 {
					t.Fatalf("invalid continuation at %d: %+v", tiles, page)
				}
				query.Offset, query.Topology = *page.Next, page.TopologyVersion
			}
			if tiles != 49 || count != 97 || pages < 2 {
				t.Fatalf("region covered %d tiles and %d entities in %d pages", tiles, count, pages)
			}
			t.Logf("validated %d real tiles and %d entities across %d bounded pages", tiles, count, pages)
		})
	}
	for _, zoom := range []struct {
		value float64
		level uint8
	}{{0.001, 0}, {0.3, 3}, {0.5, 4}, {64, 8}, {1e200, 8}} {
		query := base
		query.Zoom, query.Level, query.Limit = zoom.value, 0, 5
		for i := 0; i < 2; i++ {
			hinted, err := client.SpatialTileRegion(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			explicit := query
			explicit.Level, explicit.Zoom = zoom.level, 0
			want, err := client.SpatialTileRegion(ctx, explicit)
			if err != nil || hinted.Level != zoom.level || hinted.TileDepth != 8 || want.TileDepth != 0 ||
				hinted.Revision != want.Revision || !slices.Equal(hinted.Tiles, want.Tiles) {
				t.Fatalf("zoom %g: expected level %d and identical canonical tiles: %+v %+v %v", zoom.value, zoom.level, hinted, want, err)
			}
			if hinted.Next == nil {
				break
			}
			query.Offset, query.Topology = *hinted.Next, hinted.TopologyVersion
		}
		t.Logf("same canonical tile sample at zoom %g and level %d", zoom.value, zoom.level)
	}
	for _, invalid := range []string{"zoom=0", "zoom=-1", "zoom=NaN", "zoom=Inf", "zoom=1&zoom=2", "zoom=1&level=0"} {
		response, err := server.Client().Get(server.URL + v1.SpatialTilesPath +
			"?world=tile-region&space=overworld&bounds=1000000000240,-1999999999935,1000000000800,-1999999999650&" + invalid)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusBadRequest {
			t.Fatalf("accepted invalid zoom selection %q: %s", invalid, response.Status)
		}
	}
	bad := base
	bad.Limit, bad.Offset = 4, 2
	if _, err := client.SpatialTileRegion(ctx, bad); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("accepted a continuation lacking topology: %v", err)
	}
	bad.Topology = capabilities.Spaces[0].TopologyVersion + 1
	if _, err := client.SpatialTileRegion(ctx, bad); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("failed to reject old topology: %v", err)
	}
	bad.Offset, bad.Topology, bad.Limit = 0, 0, v1.MaxTilePage+1
	if _, err := client.SpatialTileRegion(ctx, bad); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("accepted a page beyond the tile budget: %v", err)
	}
	edge := base
	edge.Bounds = foundation.Bounds{Min: point(-10, -10), Max: point(50, 25)}
	edge.Limit = 4
	page, err := client.SpatialTileRegion(ctx, edge)
	if err != nil || page.RegionBounds.Min != origin || len(page.Tiles) != 1 || page.Tiles[0].LogicalCount != 1 {
		t.Fatalf("wrong clipped edge report: %+v %v", page, err)
	}
	response, err := server.Client().Get(server.URL + v1.SpatialTileStreamPath +
		"?world=tile-region&space=overworld&bounds=0,0,1,1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("stream accepted pagination parameters: %s", response.Status)
	}
}

func checkRegionTiles(t *testing.T, page v1.SpatialRegionPage, ordinal int) uint64 {
	t.Helper()
	var count uint64
	for _, tile := range page.Tiles {
		x, y := 2+ordinal%7, 1+ordinal/7
		want := uint64(1 + (x+y)%3)
		if tile.X != uint16(x) || tile.Y != uint16(y) || tile.LogicalCount != want {
			t.Fatalf("tile %d returned %+v, want (%d,%d) with %d entities", ordinal, tile, x, y, want)
		}
		count += want
		ordinal++
	}
	return count
}
