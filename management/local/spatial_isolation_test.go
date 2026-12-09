package local_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestSpatialTilesKeepIndependentWorldAndSpaceScopes(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -500_000, Y: -500_000},
		Max: foundation.Vec2{X: 500_000, Y: 500_000}}
	spaceConfig := func(id foundation.SpaceID) world.SpaceConfig {
		return world.SpaceConfig{ID: id, Cell: foundation.CellID(id), Bounds: bounds, ChunkSize: 32, IndexSize: 8,
			SpatialTileDepth: 6, TickInterval: time.Second, EventLimit: 8}
	}
	start := func(id foundation.WorldID, spaces ...world.SpaceConfig) (*world.World, *v1.Client, string, string) {
		t.Helper()
		kernel, err := world.New(world.Config{ID: id, Spaces: spaces})
		if err != nil {
			t.Fatal(err)
		}
		backend, err := local.New(kernel, "observation-scope-test")
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(v1.Handler(backend))
		t.Cleanup(server.Close)
		client, err := v1.NewClient(server.URL, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		return kernel, client, backend.InstanceID(), server.URL
	}
	first, left, leftInstance, leftURL := start("first", spaceConfig("shared"), spaceConfig("other"))
	second, right, rightInstance, _ := start("second", spaceConfig("shared"))
	if leftInstance == rightInstance {
		t.Fatal("distinct Runtime instances shared a Management identity")
	}
	sharedA, _ := first.Space("shared")
	otherA, _ := first.Space("other")
	sharedB, _ := second.Space("shared")
	spawn := func(space *world.Space, x, y float64) {
		t.Helper()
		if _, err := space.Spawn(ctx, entity.Spec{Kind: "same-kind", Position: foundation.Vec2{X: x, Y: y}}); err != nil {
			t.Fatal(err)
		}
	}
	spawn(sharedA, -1, 1)
	spawn(otherA, 1, -1)
	spawn(otherA, 2, -1)
	spawn(sharedB, -1, -1)
	spawn(sharedB, -2, -1)
	spawn(sharedB, -3, -1)
	query := func(w foundation.WorldID, s foundation.SpaceID) v1.TileQuery {
		return v1.TileQuery{World: w, Space: s, Level: 1, Width: 2, Height: 2}
	}
	read := func(client *v1.Client, q v1.TileQuery, instance string, tiles [4]uint64) v1.SpatialTilePage {
		t.Helper()
		result, err := client.WithInstance(instance).SpatialTiles(ctx, q)
		if err != nil || !result.Matches(q, instance) || result.WorldBounds != bounds {
			t.Fatalf("scoped tile page for %s/%s: %+v %v", q.World, q.Space, result, err)
		}
		for index, tile := range result.Tiles {
			if tile.LogicalCount != tiles[index] {
				t.Fatalf("%s/%s tile %d counted %d, want %d", q.World, q.Space, index, tile.LogicalCount, tiles[index])
			}
		}
		return result
	}

	sharedBefore := read(left, query("first", "shared"), leftInstance, [4]uint64{0, 0, 1, 0})
	unaffected := read(left, query("first", "other"), leftInstance, [4]uint64{0, 2, 0, 0})
	remote := read(right, query("second", "shared"), rightInstance, [4]uint64{3, 0, 0, 0})
	spawn(sharedA, 1, 1)
	changed := read(left, query("first", "shared"), leftInstance, [4]uint64{0, 0, 1, 1})
	if changed.Revision <= sharedBefore.Revision ||
		read(left, query("first", "other"), leftInstance, [4]uint64{0, 2, 0, 0}).Revision != unaffected.Revision ||
		read(right, query("second", "shared"), rightInstance, [4]uint64{3, 0, 0, 0}).Revision != remote.Revision {
		t.Fatal("independent Space revisions changed across scopes")
	}
	for _, q := range []v1.TileQuery{query("second", "shared"), query("first", "unknown")} {
		if _, err := left.WithInstance(leftInstance).SpatialTiles(ctx, q); !errors.Is(err, v1.ErrNotFound) {
			t.Fatalf("foreign scope returned accessible tiles: %+v %v", q, err)
		}
	}
	if _, err := left.WithInstance(rightInstance).SpatialTiles(ctx, query("first", "shared")); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("foreign instance returned accessible tiles: %v", err)
	}
	response, err := http.Get(leftURL + v1.SpatialTilesPath + "?world=first&space=shared&instance=" + rightInstance)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("raw Management accepted an unrelated instance: %s", response.Status)
	}
	t.Log("1,000,000 by 1,000,000 world units; independent tile counts and revisions in two actual Worlds and three Space scopes")
}
