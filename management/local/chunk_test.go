package local_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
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
