package local_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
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

func TestSpatialTileWatchStreamsRuntimeChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	space, server := spatialTileStreamRuntime(t)
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.SpatialTileStreamQuery) {
		t.Fatalf("stream capability: %+v %v", caps.Queries, err)
	}
	client = client.WithInstance(caps.InstanceID)
	q := v1.TileQuery{World: caps.WorldID, Space: "map", Level: 4, Width: 16, Height: 16}
	actor, err := space.Spawn(ctx, entity.Spec{Kind: "traveler", Position: foundation.Vec2{X: -5, Y: 1}})
	if err != nil {
		t.Fatal(err)
	}

	watch, stop := context.WithCancel(ctx)
	defer stop()
	var initialID string
	var snapshotBytes int
	err = client.WatchSpatialTiles(watch, q, func(frame v1.SpatialTileFrame, full v1.SpatialTilePage) error {
		index := func(x, y int) int { return y*16 + x }
		payload, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		switch frame.Sequence {
		case 1:
			initialID, snapshotBytes = frame.StreamID, len(payload)
			if frame.Type != "snapshot" || full.LogicalCount != 1 || len(full.Tiles) != 256 || full.Tiles[index(5, 8)].LogicalCount != 1 {
				t.Fatalf("initial Runtime page: %+v", full)
			}
			return space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 5, Y: 1}})
		case 2:
			if frame.Type != "delta" || frame.Base != 1 || len(frame.Page.Tiles) != 2 || full.LogicalCount != 1 ||
				full.Tiles[index(5, 8)].LogicalCount != 0 || full.Tiles[index(10, 8)].LogicalCount != 1 {
				t.Fatalf("movement stream delta: %+v", frame)
			}
			if len(payload) >= snapshotBytes {
				t.Fatalf("delta bytes %d >= snapshot bytes %d", len(payload), snapshotBytes)
			}
			t.Logf("256-tile snapshot %d bytes; cross-tile movement delta %d bytes", snapshotBytes, len(payload))
		case 3:
			if frame.Type != "delta" || len(frame.Page.Tiles) != 0 || full.Tiles[index(10, 8)].LogicalCount != 1 {
				t.Fatalf("idle runtime did not keep the baseline alive: %+v", frame)
			}
			stop()
		default:
			t.Fatalf("unexpected frame %d", frame.Sequence)
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || initialID == "" {
		t.Fatalf("stream cancellation: %v", err)
	}
	done := errors.New("new snapshot received")
	err = client.WatchSpatialTiles(ctx, q, func(frame v1.SpatialTileFrame, full v1.SpatialTilePage) error {
		if frame.StreamID == initialID || frame.Type != "snapshot" || frame.Sequence != 1 || full.LogicalCount != 1 ||
			full.Tiles[8*16+10].LogicalCount != 1 {
			t.Fatalf("reconnect did not restore a fresh Runtime baseline: %+v", frame)
		}
		return done
	})
	if !errors.Is(err, done) {
		t.Fatalf("reconnect: %v", err)
	}
}

func TestSpatialTileClientRejectsMissingAndStaleRuntimeFrames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	space, server := spatialTileStreamRuntime(t)
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	q := v1.TileQuery{World: caps.WorldID, Space: "map", Level: 1, Width: 2, Height: 2}
	position := foundation.Vec2{X: -5, Y: 1}
	actor, err := space.Spawn(ctx, entity.Spec{Kind: "traveler", Position: position})
	if err != nil {
		t.Fatal(err)
	}

	capture := func(n int) [][]byte {
		t.Helper()
		params := "?world=" + string(q.World) + "&space=map&level=1&width=2&height=2&instance=" + caps.InstanceID
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+v1.SpatialTileStreamPath+params, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("live aggregate response: %s", response.Status)
		}
		stream := bufio.NewReader(response.Body)
		frames := make([][]byte, n)
		for i := range frames {
			frames[i], err = stream.ReadBytes('\n')
			if err != nil {
				t.Fatal(err)
			}
		}
		return frames
	}
	old := capture(3)
	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 5, Y: 1}}); err != nil {
		t.Fatal(err)
	}
	current := capture(2)

	var currentID string
	for _, trial := range []struct {
		name   string
		frames [][]byte
		want   error
		count  int
		x      uint16
	}{
		{"gap", [][]byte{old[0], old[2]}, v1.ErrUnavailable, 1, 0},
		{"reconnect", current, io.EOF, 2, 1},
		{"previous generation", [][]byte{current[0], old[1]}, v1.ErrUnavailable, 1, 1},
		{"duplicate", [][]byte{current[0], current[1], current[1]}, v1.ErrUnavailable, 2, 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			callbacks := 0
			stream := bytes.NewReader(bytes.Join(trial.frames, nil))
			err := v1.ReadSpatialTileStream(ctx, stream, q, caps.InstanceID,
				func(frame v1.SpatialTileFrame, page v1.SpatialTilePage, _ int) error {
					callbacks++
					if frame.Sequence != uint64(callbacks) || page.LogicalCount != 1 ||
						len(page.Tiles) != 4 || page.Tiles[2+trial.x].LogicalCount != 1 {
						t.Fatalf("invalid applied live page: %+v", page)
					}
					if trial.name == "gap" {
						if frame.StreamID == "" {
							t.Fatal("live source did not assign a stream ID")
						}
						currentID = frame.StreamID
					} else if frame.StreamID == currentID {
						t.Fatal("reconnect reused the old stream ID")
					}
					return nil
				})
			if !errors.Is(err, trial.want) || callbacks != trial.count {
				t.Fatalf("received %d pages, error = %v, want %d pages and %v", callbacks, err, trial.count, trial.want)
			}
		})
	}
}

func TestSpatialTileWatchAdmissionReleasesOnDisconnect(t *testing.T) {
	_, server := spatialTileStreamRuntime(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	url := server.URL + v1.SpatialTileStreamPath + "?world=tile-stream&space=map"
	open := func() *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = response.Body.Close() })
		return response
	}
	first := make([]*http.Response, 4)
	for i := range first {
		first[i] = open()
		if first[i].StatusCode != http.StatusOK {
			t.Fatalf("stream %d rejected: %s", i, first[i].Status)
		}
		if _, err := bufio.NewReader(first[i].Body).ReadBytes('\n'); err != nil {
			t.Fatal(err)
		}
	}
	busy := open()
	if busy.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("fifth stream should be rejected: %s", busy.Status)
	}
	_ = busy.Body.Close()
	finite, err := server.Client().Get(server.URL + v1.SpatialTilesPath + "?world=tile-stream&space=map")
	if err != nil {
		t.Fatal(err)
	}
	_ = finite.Body.Close()
	if finite.StatusCode != http.StatusOK {
		t.Fatalf("streams occupied the finite capacity: %s", finite.Status)
	}
	_ = first[0].Body.Close()
	for {
		replacement := open()
		if replacement.StatusCode == http.StatusOK {
			_ = replacement.Body.Close()
			break
		}
		_ = replacement.Body.Close()
		if replacement.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("unexpected stream response after disconnect: %s", replacement.Status)
		}
		select {
		case <-ctx.Done():
			t.Fatal("stream slot not released after disconnect")
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func TestSpatialTilesFilterIndexedKinds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	space, server := spatialTileStreamRuntime(t)
	reader, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := reader.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.SpatialTileKindsQuery) ||
		!slices.Equal(caps.Spaces[0].SpatialTileKinds, []string{"statue", "traveler"}) {
		t.Fatalf("kind capability: %+v / %v", caps, err)
	}
	client := reader.WithInstance(caps.InstanceID)
	add := func(kind string, x float64) foundation.EntityID {
		t.Helper()
		id, err := space.Spawn(ctx, entity.Spec{Kind: kind, Position: foundation.Vec2{X: x, Y: 1}})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	actor := add("traveler", -5)
	add("statue", -5)
	add("unindexed", 5)
	q := v1.TileQuery{World: "tile-stream", Space: "map", Kind: "traveler", Level: 4, Width: 16, Height: 16}
	whole := q
	whole.Kind = ""
	all, err := client.SpatialTiles(ctx, whole)
	if err != nil || all.EntityKind != "" || all.LogicalCount != 3 {
		t.Fatalf("full Space count: %+v / %v", all, err)
	}
	unknown := q
	unknown.Kind = "unindexed"
	if _, err := client.SpatialTiles(ctx, unknown); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("unindexed category: %v", err)
	}
	duplicate, err := server.Client().Get(server.URL + v1.SpatialTilesPath + "?world=tile-stream&space=map&kind=a&kind=b")
	if err != nil {
		t.Fatal(err)
	}
	_ = duplicate.Body.Close()
	if duplicate.StatusCode != http.StatusBadRequest {
		t.Fatalf("ambiguous category was accepted: %s", duplicate.Status)
	}
	unchanged := q
	unchanged.Kind = "statue"
	statue, err := client.SpatialTiles(ctx, unchanged)
	if err != nil || statue.EntityKind != "statue" || statue.LogicalCount != 1 {
		t.Fatalf("first statue baseline: %+v / %v", statue, err)
	}
	done := errors.New("verified")
	const west, east = 8*16 + 5, 8*16 + 10
	err = client.WatchSpatialTiles(ctx, q, func(frame v1.SpatialTileFrame, page v1.SpatialTilePage) error {
		if page.EntityKind != q.Kind {
			t.Fatalf("wrong category in frame: %+v", page)
		}
		switch frame.Sequence {
		case 1:
			if page.LogicalCount != 1 || page.Tiles[west].LogicalCount != 1 || page.Tiles[east].LogicalCount != 0 {
				t.Fatalf("filtered initial tiles: %+v / %+v", page.Tiles[west], page.Tiles[east])
			}
			return space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 5, Y: 1}})
		case 2:
			if frame.Type != "delta" || len(frame.Page.Tiles) != 2 || page.LogicalCount != 1 ||
				page.Tiles[west].LogicalCount != 0 || page.Tiles[east].LogicalCount != 1 {
				t.Fatalf("filtered move: %+v", frame)
			}
			other, err := client.SpatialTiles(ctx, unchanged)
			if err != nil || other.Revision != statue.Revision || other.Tiles[west] != statue.Tiles[west] {
				t.Fatalf("movement changed an independent index: %+v, %v", other, err)
			}
			return space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Despawn})
		case 3:
			if frame.Type != "delta" || len(frame.Page.Tiles) != 1 || page.LogicalCount != 0 || page.Tiles[east].LogicalCount != 0 {
				t.Fatalf("filtered removal: %+v", frame)
			}
			return done
		default:
			t.Fatalf("unexpected sequence: %+v", frame)
			return nil
		}
	})
	if !errors.Is(err, done) {
		t.Fatal(err)
	}
}

func spatialTileStreamRuntime(t *testing.T) (*world.Space, *httptest.Server) {
	t.Helper()
	kernel, err := world.New(world.Config{ID: "tile-stream", Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "main", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		SpatialTileDepth: 4, SpatialTileKinds: []string{"traveler", "statue"}, SpatialTileMovers: true, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	backend, err := local.New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	t.Cleanup(server.Close)
	return space, server
}

func TestSpatialMoverTilesStreamActualScheduling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	space, server := spatialTileStreamRuntime(t)
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !caps.Spaces[0].SpatialTileMovers || !slices.Contains(caps.Queries, v1.SpatialTileMoversQuery) {
		t.Fatalf("mover capability: %+v %v", caps, err)
	}
	q := v1.TileQuery{World: caps.WorldID, Space: "map", Population: v1.TileScheduledMovers, Level: 1, Width: 2, Height: 2}
	id, err := space.Spawn(ctx, entity.Spec{Kind: "traveler", Position: foundation.Vec2{X: -1, Y: -1}})
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("mover samples captured")
	var all v1.SpatialTilePage
	err = client.WatchSpatialTiles(ctx, q, func(frame v1.SpatialTileFrame, page v1.SpatialTilePage) error {
		if page.Population != q.Population || page.Coverage != v1.TileCoverageComplete || page.Consistency != v1.TileConsistencySpace {
			t.Fatalf("wrong sample scope: %+v", page)
		}
		switch frame.Sequence {
		case 1:
			if frame.Type != "snapshot" || page.LogicalCount != 0 {
				t.Fatalf("stationary entity in initial mover sample: %+v", frame)
			}
			unfiltered := q
			unfiltered.Population = ""
			all, err = client.SpatialTiles(ctx, unfiltered)
			if err != nil || all.LogicalCount != 1 || all.Population != "" {
				t.Fatalf("unfiltered observations changed: %+v %v", all, err)
			}
			return space.Apply(ctx, entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}})
		case 2:
			if frame.Type != "delta" || frame.Base != 1 || len(frame.Page.Tiles) != 1 || page.LogicalCount != 1 || page.Tiles[0].LogicalCount != 1 {
				t.Fatalf("velocity activation was not streamed: %+v", frame)
			}
			region := v1.TileRegionQuery{World: q.World, Space: q.Space, Population: q.Population, Level: q.Level,
				Bounds: foundation.Bounds{Min: foundation.Vec2{X: -2, Y: -2}, Max: foundation.Vec2{X: -0.5, Y: -0.5}}, Limit: 1}
			sampled, err := client.SpatialTileRegion(ctx, region)
			if err != nil || sampled.Population != q.Population || sampled.LogicalCount != 1 || sampled.Tiles[0].LogicalCount != 1 {
				t.Fatalf("mover spatial region: %+v %v", sampled, err)
			}
			return space.Apply(ctx, entity.Command{Target: id, Kind: entity.SetVelocity})
		case 3:
			if len(frame.Page.Tiles) != 1 || page.LogicalCount != 0 || page.Tiles[0].LogicalCount != 0 {
				t.Fatalf("velocity stop did not remove mover: %+v", frame)
			}
			return stop
		default:
			t.Fatalf("unexpected frame %d", frame.Sequence)
			return stop
		}
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
}
