package local_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestManagementReadsCanonicalState(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -8, Y: -8}, Max: foundation.Vec2{X: 8, Y: 8}}
	w, err := world.New(world.Config{ID: "live", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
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
	requireOpenObservers := func(want string) {
		t.Helper()
		metrics, err := client.Diagnostics(ctx, "live", "space")
		if err != nil || !slices.ContainsFunc(metrics, func(metric v1.Metric) bool {
			return metric.Name == "observers.open" && metric.Scope == "space" && metric.Value == want &&
				metric.Source == "world.Space" && metric.Type == "gauge" && !metric.SampledAt.IsZero()
		}) {
			t.Fatalf("open cursor count %s: %+v %v", want, metrics, err)
		}
	}
	requireOpenObservers("0")
	observer := space.NewObserver()
	requireOpenObservers("1")
	region, err := interest.Rectangle(foundation.Bounds{Min: foundation.Vec2{X: -3, Y: -1}, Max: foundation.Vec2{X: -.25, Y: 1}})
	if err != nil {
		t.Fatal(err)
	}
	visible := func(entity.View) bool { return true }
	if _, err := observer.Resync(region, visible); err != nil {
		t.Fatal(err)
	}
	old, _ := space.Owner(first)
	if err := space.Apply(ctx, entity.Command{Target: first, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	frame, err := observer.Pull(region, visible)
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].Kind != interest.Leave || frame.Changes[0].ID != first {
		t.Fatalf("expected a real AOI leave, got %+v %v", frame, err)
	}
	copiedCursor := *observer
	observer.Close()
	copiedCursor.Close()
	requireOpenObservers("0")
	if _, err := observer.Pull(region, visible); !errors.Is(err, world.ErrObserverClosed) {
		t.Fatalf("closed observer still returned a frame: %v", err)
	}
	after, err := client.Entity(ctx, "live", "space", first)
	if err != nil || after.ID != before.ID || after.SpatialCell != "east" || after.AuthorityCell != "east" || after.Epoch != before.Epoch+1 {
		t.Fatalf("cross-cell detail %+v %v", after, err)
	}
	if err := space.ApplyAtAuthority(ctx, old, entity.Command{Target: first, Kind: entity.Move}); !errors.Is(err, world.ErrStaleAuthority) {
		t.Fatalf("old authority can still write: %v", err)
	}
	for _, kind := range []string{"world.created", "entity.created", "spatial.cell.changed", "authority.local.changed", "entity.state.changed", "authority.rejected"} {
		query := v1.EventQuery{World: "live", Space: "space", Type: kind, Worker: "local"}
		if kind != "world.created" {
			query.Entity = first
		}
		events, err := client.Events(ctx, query)
		if err != nil || len(events.Events) != 1 {
			t.Fatalf("missing in-process event %s: %+v %v", kind, events, err)
		}
		event := events.Events[0]
		if event.EventOrigin != v1.NativeRuntimeEvent || event.SourceID != "local" || event.WorkerID != "" ||
			event.InstanceID != caps.InstanceID || event.LogicalTick == nil || *event.LogicalTick != 0 ||
			event.SimTimeNS == nil || *event.SimTimeNS != 0 || event.TopologyVersion != caps.Spaces[0].TopologyVersion {
			t.Fatalf("incorrect local event scope or logical time: %+v", event)
		}
		if kind == "authority.local.changed" || kind == "authority.rejected" {
			payload, ok := event.Payload.(map[string]any)
			if !ok || event.Epoch != after.Epoch || payload["authorityCell"] != "east" || payload["previousCell"] != "west" {
				t.Fatalf("local authority lifecycle differs from runtime inspection: %+v", event)
			}
		}
	}
	removed, err := space.Spawn(ctx, entity.Spec{Kind: "for-removal", Position: foundation.Vec2{X: 6}})
	if err != nil {
		t.Fatal(err)
	}
	if err := space.Apply(ctx, entity.Command{Target: removed, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	query := v1.EventQuery{World: "live", Space: "space", Type: "entity.deleted", Entity: removed}
	events, err := client.Events(ctx, query)
	if err != nil || len(events.Events) != 1 || events.Events[0].EntityID != removed {
		t.Fatalf("local despawn not observed: %+v %v", events, err)
	}
	q.Worker = "fake"
	if _, err := client.Snapshot(ctx, q); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("unexpected Worker filter result: %v", err)
	}
	if _, err := client.Entity(ctx, "wrong-world", "space", first); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("world isolation: %v", err)
	}
	metrics, err := client.Diagnostics(ctx, "live", "space")
	if err != nil {
		t.Fatal(err)
	}
	spaceMetrics, processMetrics := 0, 0
	for _, metric := range metrics {
		switch metric.Source {
		case "world.Space":
			if metric.Scope == "space" {
				spaceMetrics++
			}
		case "go.runtime.metrics":
			if metric.Scope == "hosted-process" {
				processMetrics++
			}
		}
		if metric.SampledAt.IsZero() || metric.Source == "" || metric.Unit == "" || metric.Value == "" || metric.Type == "" {
			t.Errorf("missing metric metadata %+v", metric)
		}
	}
	if spaceMetrics != 6 || processMetrics == 0 {
		t.Fatalf("canonical Space or process metrics were lost: %+v", metrics)
	}
	for _, spec := range []struct {
		kind string
		id   foundation.EntityID
	}{
		{"observer.created", 0}, {"observer.resynced", 0}, {"observer.closed", 0}, {"aoi.enter", first}, {"aoi.leave", first},
	} {
		page, err := client.Events(ctx, v1.EventQuery{World: "live", Space: "space", Type: spec.kind, Entity: spec.id})
		if err != nil || len(page.Events) != 1 {
			t.Fatalf("missing %s: %+v %v", spec.kind, page, err)
		}
		payload, ok := page.Events[0].Payload.(map[string]any)
		if !ok || payload["observerId"] != "1" || (spec.kind == "aoi.enter" && payload["reset"] != true) {
			t.Fatalf("native observer scope or resync flag missing: %+v", page.Events[0])
		}
	}
	cellObserver, err := space.NewCellObserver("west")
	if err != nil {
		t.Fatal(err)
	}
	fullObserver := space.NewObserver()
	requireOpenObservers("2")
	cellObserver.Close()
	requireOpenObservers("1")
	fullObserver.Close()
	requireOpenObservers("0")
	ghosts, err := client.Events(ctx, v1.EventQuery{World: "live", Space: "space", Entity: first, Type: "ghost.created"})
	if err != nil || len(ghosts.Events) != 2 || ghosts.Events[0].CellID != "east" || ghosts.Events[1].CellID != "west" {
		t.Fatalf("ghost replicas do not match real spatial and authority changes: %+v %v", ghosts, err)
	}
	removedGhost, err := client.Events(ctx, v1.EventQuery{World: "live", Space: "space", Entity: first, Type: "ghost.removed"})
	if err != nil || len(removedGhost.Events) != 1 || removedGhost.Events[0].CellID != "east" {
		t.Fatalf("ghost removal does not match the former replica: %+v %v", removedGhost, err)
	}
	schedule := entity.Command{Target: first, Kind: entity.SetComponent, Key: "timer-verified",
		Component: entity.Component{Public: true, Data: []byte("applied")}}
	fire, err := space.Schedule(ctx, foundation.SimTime(time.Second), schedule)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := space.Schedule(ctx, foundation.SimTime(2*time.Second), schedule)
	if err != nil || !space.CancelEvent(cancelled) {
		t.Fatalf("expected a cancellable runtime timer: %v", err)
	}
	if _, err := space.Step(ctx); err != nil {
		t.Fatal(err)
	}
	for _, sample := range []struct {
		kind     string
		id       uint64
		deadline foundation.SimTime
	}{
		{"timer.cancelled", uint64(cancelled), foundation.SimTime(2 * time.Second)},
		{"timer.fired", uint64(fire), foundation.SimTime(time.Second)},
	} {
		events, err := client.Events(ctx, v1.EventQuery{World: "live", Space: "space", Entity: first, Type: sample.kind})
		if err != nil || len(events.Events) != 1 {
			t.Fatalf("missing %s from in-process Runtime: %+v %v", sample.kind, events, err)
		}
		payload, ok := events.Events[0].Payload.(map[string]any)
		if !ok || payload["timerId"] != strconv.FormatUint(sample.id, 10) ||
			payload["deadlineNs"] != strconv.FormatInt(int64(sample.deadline), 10) {
			t.Fatalf("unexpected logical timer data: %+v", events.Events[0])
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

func TestProfileDiagnosticsRemainScopedAndPreserveExactRuntimeValues(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -4, Y: -4}, Max: foundation.Vec2{X: 4, Y: 4}}
	w, err := world.New(world.Config{ID: "profile-world", Spaces: []world.SpaceConfig{
		{ID: "primary", Cell: "main", Bounds: bounds, ChunkSize: 2, IndexSize: 1, TickInterval: time.Second, EventLimit: 4},
		{ID: "archive", Cell: "stored", Bounds: bounds, ChunkSize: 2, IndexSize: 1, TickInterval: time.Second, EventLimit: 4},
	}})
	if err != nil {
		t.Fatal(err)
	}
	primary, _ := w.Space("primary")
	id, err := primary.Spawn(ctx, entity.Spec{Kind: "counter", Components: map[string]entity.Component{
		"amount": {Public: true, Data: []byte("9007199254740993")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	const name = "profile.validation.amount"
	actual := local.ProfileMetric{Name: "amount", Unit: "event", Type: "counter",
		Read: func(ctx context.Context, scope foundation.SpaceID) (local.MetricSample, error) {
			space, _ := w.Space(scope)
			record, err := space.InspectEntity(ctx, id)
			return local.MetricSample{Value: string(record.Components["amount"]), SampledAt: time.Now()}, err
		}}
	invalid := local.ProfileMetric{Name: "invalid", Unit: "event", Type: "gauge",
		Read: func(context.Context, foundation.SpaceID) (local.MetricSample, error) {
			return local.MetricSample{Value: "NaN", SampledAt: time.Now()}, nil
		}}
	for _, metrics := range [][]local.ProfileMetric{{actual, actual}, make([]local.ProfileMetric, 17)} {
		if _, err := local.NewWithProfile(w, local.ProfileOptions{Name: "validation", Metrics: metrics}); err == nil {
			t.Fatal("invalid metric registration was accepted")
		}
	}
	registrations := []local.ProfileMetric{actual, invalid}
	backend, err := local.NewWithProfile(w, local.ProfileOptions{Name: "validation", Version: "v1", Metrics: registrations})
	if err != nil {
		t.Fatal(err)
	}
	registrations[0].Name = "later_mutation"
	service := httptest.NewServer(v1.Handler(backend))
	defer service.Close()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Diagnostics, name) || caps.ProfileVersion != "v1" {
		t.Fatalf("missing declared metric and version: %+v %v", caps, err)
	}
	check := func(want string) {
		t.Helper()
		metrics, err := client.Diagnostics(ctx, "profile-world", "primary")
		if err != nil {
			t.Fatal(err)
		}
		index := slices.IndexFunc(metrics, func(m v1.Metric) bool { return m.Name == name })
		if index < 0 {
			t.Fatalf("missing %s: %+v", name, metrics)
		}
		m := metrics[index]
		if m.Value != want || m.Type != "counter" || m.Unit != "event" || m.Scope != "primary" ||
			m.Source != "profile.validation" || m.InstanceID != caps.InstanceID || m.SampledAt.IsZero() {
			t.Fatalf("wrong diagnostic value or provenance: %+v", m)
		}
		if slices.ContainsFunc(metrics, func(m v1.Metric) bool { return m.Name == "profile.validation.invalid" }) {
			t.Fatal("invalid diagnostic sample was serialized")
		}
	}
	check("9007199254740993")
	if err := primary.Apply(ctx, entity.Command{Kind: entity.SetComponent, Target: id, Key: "amount",
		Component: entity.Component{Public: true, Data: []byte("9007199254740994")}}); err != nil {
		t.Fatal(err)
	}
	check("9007199254740994")
	archive, err := client.Diagnostics(ctx, "profile-world", "archive")
	if err != nil || slices.ContainsFunc(archive, func(m v1.Metric) bool { return strings.HasPrefix(m.Name, "profile.") }) {
		t.Fatalf("absent samples were transferred into another Space: %+v %v", archive, err)
	}
	if _, err := client.Diagnostics(ctx, "foreign-world", "primary"); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("foreign World was accepted: %v", err)
	}
}
