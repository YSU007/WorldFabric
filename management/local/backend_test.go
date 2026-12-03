package local_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestManagementReadsCanonicalState(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -8, Y: -8}, Max: foundation.Vec2{X: 8, Y: 8}}
	w, err := world.New(world.Config{ID: "live", Spaces: []world.SpaceConfig{{
		ID: "space", Bounds: bounds, ChunkSize: 2, IndexSize: 1, GhostMargin: 4,
		TickInterval: time.Second, EventLimit: 4,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 8}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -8}, Max: bounds.Max}},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := w.Space("space")
	const first foundation.EntityID = 1<<53 + 1
	if err := space.SpawnAssigned(ctx, first, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -1},
		Components: map[string]entity.Component{"public": {Public: true, Data: []byte("visible")},
			"private": {Data: []byte("secret")}}}); err != nil {
		t.Fatal(err)
	}
	id, err := space.Spawn(ctx, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -2}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := space.Spawn(ctx, entity.Spec{Kind: "other", Position: foundation.Vec2{X: 4}}); err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(w, "test")
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(localhttp.Guard(v1.Handler(backend)))
	defer service.Close()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || caps.WorldID != "live" || len(caps.Spaces) != 1 || len(caps.Spaces[0].Cells) != 2 || len(caps.Control) != 0 {
		t.Fatalf("capabilities %+v %v", caps, err)
	}
	q := v1.Query{World: "live", Space: "space", Bounds: bounds, Cell: "west", AuthorityCell: "west", Kind: "unit", Limit: 1}
	page, err := client.Snapshot(ctx, q)
	if err != nil || len(page.Entities) != 1 || page.Entities[0].ID != first || page.Next != first || page.TotalEntities == nil || *page.TotalEntities != 3 {
		t.Fatalf("first page %+v %v", page, err)
	}
	q.After = first
	page, err = client.Snapshot(ctx, q)
	if err != nil || len(page.Entities) != 1 || page.Entities[0].ID != id || page.Next != 0 {
		t.Fatalf("second page %+v %v", page, err)
	}
	before, err := client.Entity(ctx, "live", "space", first)
	if err != nil || before.AuthorityCell != "west" || before.SpatialCell != "west" || len(before.Ghosts) != 1 ||
		before.Ghosts[0].ReplicaCell != "east" || len(before.Components) != 1 || string(before.Components["public"]) != "visible" {
		t.Fatalf("detail %+v %v", before, err)
	}
	raw, err := json.Marshal(before)
	if err != nil || !strings.Contains(string(raw), `"id":"`+strconv.FormatUint(uint64(first), 10)+`"`) {
		t.Fatalf("ID lost in wire representation: %s, %v", raw, err)
	}
	old, _ := space.Owner(first)
	if err := space.Apply(ctx, entity.Command{Target: first, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	after, err := client.Entity(ctx, "live", "space", first)
	if err != nil || after.ID != before.ID || after.SpatialCell != "east" || after.AuthorityCell != "east" || after.Epoch != before.Epoch+1 {
		t.Fatalf("cross-cell detail %+v %v", after, err)
	}
	if err := space.ApplyAtAuthority(ctx, old, entity.Command{Target: first, Kind: entity.Move}); !errors.Is(err, world.ErrStaleAuthority) {
		t.Fatalf("old authority can still write: %v", err)
	}
	q.Worker = "fake"
	if _, err := client.Snapshot(ctx, q); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("unexpected Worker filter result: %v", err)
	}
	if _, err := client.Entity(ctx, "wrong-world", "space", first); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("world isolation: %v", err)
	}
	metrics, err := client.Diagnostics(ctx, "live", "space")
	if err != nil || len(metrics) != 5 {
		t.Fatalf("metrics %+v %v", metrics, err)
	}
	for _, metric := range metrics {
		if metric.SampledAt.IsZero() || metric.Source == "" || metric.Unit == "" || metric.Value == "" || metric.Type == "" {
			t.Errorf("missing metric metadata %+v", metric)
		}
	}
}

func TestHTTPRejectsUnscopedMalformedAndCrossOriginQueries(t *testing.T) {
	w, err := world.New(world.Config{ID: "live", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "origin", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 2, IndexSize: 1, TickInterval: time.Second, EventLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(w, "test")
	if err != nil {
		t.Fatal(err)
	}
	handler := localhttp.Guard(v1.Handler(backend))
	for _, tc := range []struct {
		method, path, origin string
		status               int
	}{
		{"GET", "/snapshot", "", 400},
		{"GET", "/snapshot?world=live&space=space&bounds=NaN,0,1,1", "", 400},
		{"GET", "/snapshot?world=live&space=space&bounds=0,0,1,1&limit=513", "", 400},
		{"GET", "/capabilities", "https://other.invalid", 403},
		{"POST", "/control", "", 501},
	} {
		t.Run(tc.path+tc.origin, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "http://127.0.0.1:8092"+v1.Prefix+tc.path, nil)
			req.Header.Set("Origin", tc.origin)
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.status {
				t.Fatalf("%s: status %d: %s", tc.path, res.Code, res.Body)
			}
		})
	}
	if _, err := v1.ParseQuery(url.Values{"world": {"live"}, "space": {"space"}, "bounds": {"2,0,1,1"}}); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("reversed bounds: %v", err)
	}
}

func TestManagementObservationWithoutStudio(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	w, err := world.New(world.Config{ID: "world", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "cell", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 10}},
		ChunkSize: 2, IndexSize: 2, TickInterval: time.Second, EventLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("space")
	b, err := local.New(w, "test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(localhttp.Guard(v1.Handler(b)))
	defer server.Close()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet,
		server.URL+v1.Prefix+"/observe?world=world&space=space&bounds=0,0,10,10", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := server.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	stream := json.NewDecoder(res.Body)
	var first v1.Frame
	if err := stream.Decode(&first); err != nil || first.Type != "snapshot" || first.Snapshot == nil || first.Sequence != 1 || len(first.Snapshot.Entities) != 0 {
		t.Fatalf("management NDJSON snapshot %+v %v", first, err)
	}
	id, err := s.Spawn(ctx, entity.Spec{Kind: "probe", Position: foundation.Vec2{X: 1, Y: 1}})
	if err != nil {
		t.Fatal(err)
	}
	var next v1.Frame
	if err := stream.Decode(&next); err != nil || next.StreamID != first.StreamID || next.Base != first.Sequence ||
		next.Delta == nil || len(next.Delta.Upsert) != 1 || next.Delta.Upsert[0].ID != id ||
		len(next.Delta.Events) != 1 || next.Delta.Events[0].Type != "observed.enter" {
		t.Fatalf("management NDJSON delta %+v %v", next, err)
	}
}
