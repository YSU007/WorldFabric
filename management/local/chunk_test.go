package local_test

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestChunkMetadataMatchesWorldMapVersionAndScope(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	kernel, err := world.New(world.Config{ID: "map-world", Spaces: []world.SpaceConfig{
		{ID: "one", Cell: "a", Bounds: bounds, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8},
		{ID: "two", Cell: "b", Bounds: bounds, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8},
	}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("one")
	grid := foundation.GridCoord{X: -2, Y: 1}
	key := world.ChunkID{World: kernel.ID(), Space: space.ID(), GridCoord: grid}
	for i, data := range [][]byte{[]byte("first"), []byte("opaque map bytes")} {
		version, err := space.WriteChunk(ctx, key, foundation.Version(i), data)
		if err != nil || version != foundation.Version(i+1) {
			t.Fatalf("write actual map: %v, %v", version, err)
		}
	}
	backend, err := local.New(kernel, "map")
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(v1.Handler(backend))
	defer service.Close()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.ChunkQuery) {
		t.Fatalf("chunk capability missing: %+v %v", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	got, err := client.InspectChunk(ctx, kernel.ID(), space.ID(), grid)
	if err != nil || got.Version != 2 || got.Bytes != len("opaque map bytes") || got.Source != v1.ChunkLocalState {
		t.Fatalf("chunk metadata does not match Runtime record: %+v, %v", got, err)
	}
	if _, err := client.InspectChunk(ctx, kernel.ID(), "two", grid); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("same coordinate leaked across Spaces: %v", err)
	}
	if _, err := client.InspectChunk(ctx, "other", space.ID(), grid); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("same coordinate leaked across Worlds: %v", err)
	}
	response, err := http.Get(service.URL + v1.ChunkPath + "/-2/1?world=map-world&space=one")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK || !strings.Contains(string(body), `"version":"2"`) ||
		strings.Contains(string(body), `"data"`) || strings.Contains(string(body), "opaque map bytes") {
		t.Fatalf("invalid metadata-only wire response: %s, %v", body, err)
	}
	aborted, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := client.InspectChunk(aborted, kernel.ID(), space.ID(), grid); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled inspection continued: %v", err)
	}
}

func TestChunkPopulationUsesLivePlacementsWithoutMapRecords(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	config := world.SpaceConfig{ID: "map", Bounds: bounds, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8}
	other := config
	other.ID, other.Cell = "other", "other-home"
	config.Cells = []partition.Cell{
		{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{X: -6, Y: 16}}},
		{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -6, Y: -16}, Max: bounds.Max}},
	}
	kernel, err := world.New(world.Config{ID: "chunk-population", Spaces: []world.SpaceConfig{config, other}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space(config.ID)
	var first foundation.EntityID
	for i, x := range []float64{-8, math.Nextafter(-4, -math.MaxFloat64), -4} {
		id, err := space.Spawn(ctx, entity.Spec{Kind: "scout", Position: foundation.Vec2{X: x, Y: 4}})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = id
		}
	}
	backend, err := local.New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(v1.Handler(backend))
	defer service.Close()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.ChunkPopulationQuery) || !caps.Spaces[0].ChunkPopulation {
		t.Fatalf("missing Chunk population capability: %+v %v", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	check := func(space foundation.SpaceID, x int64, want uint64) {
		t.Helper()
		report, err := client.ChunkPopulation(ctx, kernel.ID(), space, foundation.GridCoord{X: x, Y: 1})
		if err != nil || report.LogicalCount != want {
			t.Fatalf("actual Chunk placement count for %s (%d, 1): %+v %v, want %d", space, x, report, err, want)
		}
	}
	window := v1.ChunkPopulationWindow{X: -2, Y: 1, Width: 2, Height: 1}
	checkWindow := func(west, east uint64) {
		t.Helper()
		page, err := client.ChunkPopulations(ctx, kernel.ID(), "map", window)
		if err != nil || len(page.Chunks) != 2 || page.Chunks[0].LogicalCount != west || page.Chunks[1].LogicalCount != east {
			t.Fatalf("actual Chunk window count: %+v %v, want %d / %d", page, err, west, east)
		}
	}
	check("map", -2, 2)
	check("map", -1, 1)
	checkWindow(2, 1)
	check("other", -2, 0)
	if err := space.Apply(ctx, entity.Command{Target: first, Kind: entity.Move, Vector: foundation.Vec2{X: -4, Y: 4}}); err != nil {
		t.Fatal(err)
	}
	check("map", -2, 1)
	check("map", -1, 2)
	check("other", -2, 0)
	checkWindow(1, 2)
	excess := window
	excess.Width, excess.Height = 9, 8
	if _, err := client.ChunkPopulations(ctx, kernel.ID(), "map", excess); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("over-budget Chunk window was not rejected: %v", err)
	}
	if _, err := client.ChunkPopulation(ctx, kernel.ID(), "map", foundation.GridCoord{X: 10, Y: 1}); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("outside Chunk returned an incorrect scope result: %v", err)
	}
}
