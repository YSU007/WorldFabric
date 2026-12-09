package local_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestDebugObserversExposeRuntimeMembershipAndConfigurationEvents(t *testing.T) {
	ctx := context.Background()
	kernel, err := world.New(world.Config{ID: "diagnostic", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4, DebugObserverLimit: 1,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	target, err := space.Spawn(ctx, entity.Spec{Kind: "target", Position: foundation.Vec2{X: 3}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 1, MaxEntities: 16, Enabled: true}
	cursor, err := space.NewDebugObserver(ctx, world.ObserverAnchor{}, cfg, func(world.EntityInspection) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
	cfg.Radius = 4
	observation, err := cursor.Configure(ctx, 1, &cfg)
	if err != nil {
		t.Fatal(err)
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
	if err != nil || !caps.Spaces[0].DebugObservers || !slices.Contains(caps.Queries, v1.DebugObserversQuery) ||
		!slices.Contains(caps.EventTypes, runtimeevents.ObserverConfigurationChanged) {
		t.Fatalf("debug observer capabilities %+v %v", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	densityQuery := v1.DebugObserverQuery{World: caps.WorldID, Space: space.ID(), Density: true}
	density, err := client.DebugObservers(ctx, densityQuery)
	if err != nil || density.Density == nil || !slices.Contains(caps.Queries, v1.DebugObserverDensityQuery) ||
		density.Density.Total != 1 || !slices.Equal(density.Density.Cells, []v1.DebugObserverCellDensity{{Cell: "core", Count: 1}}) ||
		density.Density.OldestSampleAt != observation.SampledAt {
		t.Fatalf("retained Debug Observer density: %+v %v", density.Density, err)
	}
	if _, err := cursor.Configure(ctx, 1, &cfg); !errors.Is(err, world.ErrObserverRevision) {
		t.Fatalf("stale diagnostic configuration: %v", err)
	}
	invalid := cfg
	invalid.Radius = -1
	if _, err := cursor.Configure(ctx, 2, &invalid); !errors.Is(err, world.ErrObserverConfig) {
		t.Fatalf("invalid diagnostic configuration: %v", err)
	}
	if unchanged, err := cursor.Configure(ctx, 2, &cfg); err != nil || unchanged.Revision != 2 {
		t.Fatalf("idempotent diagnostic configuration: %+v %v", unchanged, err)
	}
	checkDiagnostics := func(wantOpen string) {
		t.Helper()
		rows, err := client.Diagnostics(ctx, "diagnostic", "map")
		if err != nil {
			t.Fatal(err)
		}
		for name, expected := range map[string]struct{ kind, value string }{
			"observers.debug.open":                     {"gauge", wantOpen},
			"observers.debug.configuration.updates":    {"counter", "1"},
			"observers.debug.configuration.rejections": {"counter", "2"},
		} {
			if !slices.Contains(caps.Diagnostics, name) || !slices.ContainsFunc(rows, func(row v1.Metric) bool {
				return row.Name == name && row.Type == expected.kind && row.Value == expected.value &&
					row.Scope == "map" && row.Source == "world.Space" && row.InstanceID == caps.InstanceID && !row.SampledAt.IsZero()
			}) {
				t.Fatalf("diagnostic %s: %+v", name, rows)
			}
		}
	}
	checkDiagnostics("1")
	query := v1.DebugObserverQuery{World: "diagnostic", Space: "map"}
	page, err := client.DebugObservers(ctx, query)
	if err != nil || !slices.Equal(page.IDs, []string{strconv.FormatUint(observation.ID, 10)}) {
		t.Fatalf("debug observer listing %+v %v", page, err)
	}
	query.Observer = observation.ID
	page, err = client.DebugObservers(ctx, query)
	if err != nil || page.Observer == nil || page.Observer.Revision != 2 || page.Observer.Effective.Radius != 4 ||
		!slices.Equal(page.Observer.Membership, []string{strconv.FormatUint(uint64(target), 10)}) {
		t.Fatalf("debug observer inspection %+v %v", page, err)
	}
	events, err := client.Events(ctx, v1.EventQuery{World: query.World, Space: query.Space, Limit: 32, Type: runtimeevents.ObserverConfigurationChanged})
	if err != nil || len(events.Events) != 1 {
		t.Fatalf("observer events %+v %v", events, err)
	}
	generic, ok := events.Events[0].Payload.(map[string]any)
	if !ok || generic["previousConfiguration"] != nil || generic["effectiveConfiguration"] != nil || events.Events[0].OperationID != "" {
		t.Fatalf("generic events exposed diagnostic configuration: %+v", events.Events)
	}
	debugQuery := v1.EventQuery{World: query.World, Space: query.Space, Limit: 32, DebugObserverID: observation.ID}
	history, err := client.Events(ctx, debugQuery)
	if err != nil || len(history.Events) < 2 {
		t.Fatalf("scoped observer history %+v %v", history, err)
	}
	var accepted, entered string
	rejections := map[string]bool{}
	for _, event := range history.Events {
		payload := event.Payload.(map[string]any)
		switch event.Type {
		case runtimeevents.ObserverConfigurationRejected:
			if !strings.HasPrefix(event.OperationID, "observer-") || rejections[event.OperationID] {
				t.Fatalf("invalid or duplicate rejected attempt: %+v", event)
			}
			rejections[event.OperationID] = true
			continue
		case runtimeevents.AOIEntered:
			if event.EntityID == target {
				entered = event.OperationID
			}
			continue
		case runtimeevents.ObserverConfigurationChanged:
			accepted = event.OperationID
		default:
			continue
		}
		previous, previousOK := payload["previousConfiguration"].(map[string]any)
		effective, effectiveOK := payload["effectiveConfiguration"].(map[string]any)
		if !previousOK || !effectiveOK || previous["radius"] != float64(1) || effective["radius"] != float64(4) ||
			payload["previouslyOverridden"] != false || payload["overridden"] != true ||
			payload["configurationRevision"] != "2" {
			t.Fatalf("observer configuration transition %+v", payload)
		}
	}
	if !strings.HasPrefix(accepted, "observer-") || entered != accepted || len(rejections) != 2 || rejections[accepted] {
		t.Fatalf("operation association changed=%q entered=%q rejected=%v", accepted, entered, rejections)
	}
	debugQuery.DebugObserverID++
	unrelated, err := client.Events(ctx, debugQuery)
	if err != nil || len(unrelated.Events) != 0 || unrelated.Next != history.Next {
		t.Fatalf("unrelated observer history %+v %v", unrelated, err)
	}
	encoded, err := json.Marshal(events.Events[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	var payload struct {
		Scope      string `json:"scope"`
		Revision   string `json:"configurationRevision"`
		ObserverID string `json:"observerId"`
	}
	if err = json.Unmarshal(encoded, &payload); err != nil || payload.Scope != "debug" ||
		payload.Revision != "2" || payload.ObserverID != strconv.FormatUint(observation.ID, 10) {
		t.Fatalf("observer event payload %s %v", encoded, err)
	}
	cursor.Close()
	checkDiagnostics("0")
	if _, err = client.DebugObservers(ctx, query); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("closed diagnostic cursor read %v", err)
	}
}

func TestDebugObserverComparisonUsesRetainedRuntimeSamples(t *testing.T) {
	ctx := context.Background()
	config := world.SpaceConfig{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4, DebugObserverLimit: 2,
	}
	other := config
	other.ID, other.Cell = "other", "other-core"
	kernel, err := world.New(world.Config{ID: "comparison", Spaces: []world.SpaceConfig{config, other}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	spawn := func(x float64) string {
		t.Helper()
		id, err := space.Spawn(ctx, entity.Spec{Kind: "real", Position: foundation.Vec2{X: x}})
		if err != nil {
			t.Fatal(err)
		}
		return strconv.FormatUint(uint64(id), 10)
	}
	west, center, east := spawn(-5), spawn(0), spawn(5)
	circle := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 3, MaxEntities: 16, Enabled: true}
	rectangle := world.ObserverConfiguration{Shape: world.ObserverRectangle, Width: 6, Height: 4, MaxEntities: 16, Enabled: true}
	allow := func(world.EntityInspection) bool { return true }
	left, err := space.NewDebugObserver(ctx, world.ObserverAnchor{Position: foundation.Vec2{X: -2.5}}, circle, allow)
	if err != nil {
		t.Fatal(err)
	}
	defer left.Close()
	right, err := space.NewDebugObserver(ctx, world.ObserverAnchor{Position: foundation.Vec2{X: 2.5}}, rectangle, allow)
	if err != nil {
		t.Fatal(err)
	}
	defer right.Close()
	leftBefore, err := left.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	rightBefore, err := right.Inspect()
	if err != nil {
		t.Fatal(err)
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
	if err != nil || !slices.Contains(caps.Queries, v1.DebugObserverComparisonQuery) {
		t.Fatalf("comparison capability %+v %v", caps.Queries, err)
	}
	client = client.WithInstance(caps.InstanceID)
	query := v1.DebugObserverQuery{World: kernel.ID(), Space: config.ID, Compare: []uint64{rightBefore.ID, leftBefore.ID}}
	get := func() *v1.DebugObserverComparison {
		t.Helper()
		got, err := client.DebugObservers(ctx, query)
		if err != nil || got.Comparison == nil {
			t.Fatalf("compare: %+v %v", got, err)
		}
		return got.Comparison
	}
	got := get()
	if !got.OldestSampleAt.Equal(leftBefore.SampledAt) || !got.NewestSampleAt.Equal(rightBefore.SampledAt) ||
		!slices.Equal(got.SharedMembers, []string{center}) || !slices.Equal(got.Rows[0].Difference, []string{east}) ||
		!slices.Equal(got.Rows[1].Difference, []string{west}) || got.Rows[0].Observer.Diagnostics == nil ||
		got.Rows[0].Observer.Diagnostics.MemberSource != v1.DebugObserverLogicalEntities ||
		got.Rows[0].Observer.Diagnostics.MembershipWindow != nil {
		t.Fatalf("initial comparison %+v", got)
	}
	if _, err := right.Sample(ctx, true); err != nil {
		t.Fatal(err)
	}
	resynced := get().Rows[0].Observer.Diagnostics.MembershipWindow
	if resynced == nil || resynced.Entered != 0 || resynced.Left != 0 || !resynced.From.Equal(rightBefore.SampledAt) {
		t.Fatalf("resync counted baseline entries as changes: %+v", resynced)
	}
	rectangle.Offset.X = -5
	if _, err := right.Configure(ctx, rightBefore.Revision, &rectangle); err != nil {
		t.Fatal(err)
	}
	got = get()
	latest := got.Rows[0].Observer
	if latest.Revision != rightBefore.Revision+1 || !slices.Equal(got.SharedMembers, []string{west, center}) ||
		latest.Diagnostics.MembershipWindow.Entered != 1 || latest.Diagnostics.MembershipWindow.Left != 1 ||
		!latest.Diagnostics.MembershipWindow.From.Equal(resynced.To) || !latest.Diagnostics.MembershipWindow.To.Equal(latest.SampledAt) ||
		latest.Diagnostics.SamplingDurationNs < 0 {
		t.Fatalf("comparison after configuration %+v", latest)
	}
	for _, negative := range []struct {
		query v1.DebugObserverQuery
		want  error
	}{
		{v1.DebugObserverQuery{World: "comparison", Space: "other", Compare: query.Compare}, v1.ErrNotFound},
		{v1.DebugObserverQuery{World: "comparison", Space: "map", Compare: []uint64{leftBefore.ID, leftBefore.ID}}, v1.ErrBadQuery},
		{v1.DebugObserverQuery{World: "comparison", Space: "map", Observer: leftBefore.ID, Compare: query.Compare}, v1.ErrBadQuery},
	} {
		if _, err := client.DebugObservers(ctx, negative.query); !errors.Is(err, negative.want) {
			t.Fatalf("unexpected query result %v for %+v", err, negative.query)
		}
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := backend.DebugObservers(cancelCtx, query); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled comparison: %v", err)
	}
	right.Close()
	if _, err := client.DebugObservers(ctx, query); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("closed sample: %v", err)
	}
}

func TestDebugObserverTargetQueryListsMultipleRuntimeCursors(t *testing.T) {
	ctx := context.Background()
	kernel, err := world.New(world.Config{ID: "observer-list", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "cell", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 16, DebugObserverLimit: 4,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	target, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: foundation.Vec2{X: 2, Y: 2}})
	if err != nil {
		t.Fatal(err)
	}
	config := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 1, MaxEntities: 4, Enabled: true}
	var anchored []string
	for _, anchor := range []world.ObserverAnchor{{Target: target}, {}, {Target: target}} {
		cursor, err := space.NewDebugObserver(ctx, anchor, config, func(world.EntityInspection) bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		defer cursor.Close()
		sample, err := cursor.Sample(ctx, false)
		if err != nil {
			t.Fatal(err)
		}
		if anchor.Target == target {
			anchored = append(anchored, strconv.FormatUint(sample.ID, 10))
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
	if err != nil || !slices.Contains(caps.Queries, v1.DebugObserverTargetQuery) {
		t.Fatalf("missing target discovery: %+v %v", caps, err)
	}
	client = client.WithInstance(caps.InstanceID)
	query := v1.DebugObserverQuery{World: "observer-list", Space: "space", Target: target}
	result, err := client.DebugObservers(ctx, query)
	if err != nil || result.Target != target || !slices.Equal(result.IDs, anchored) {
		t.Fatalf("target inventory contains unrelated cursors or lacks expected cursors: %+v %v", result, err)
	}
	query.Target++
	result, err = client.DebugObservers(ctx, query)
	if err != nil || result.Target != query.Target || len(result.IDs) != 0 {
		t.Fatalf("unrelated target leaked cursors: %+v %v", result, err)
	}
	query.Observer = 1
	if _, err := client.DebugObservers(ctx, query); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("a target filter is valid only on ID lists: %v", err)
	}
}

func TestRectangularDebugObserverUsesIndependentClosedExitMargins(t *testing.T) {
	ctx := context.Background()
	kernel, err := world.New(world.Config{ID: "diagnostic", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 32, DebugObserverLimit: 1,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	spawn := func(x, y float64) foundation.EntityID {
		t.Helper()
		id, err := space.Spawn(ctx, entity.Spec{Kind: "probe", Position: foundation.Vec2{X: x, Y: y}})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	member := spawn(4, 1)
	candidate := spawn(6, 3)
	config := world.ObserverConfiguration{
		Shape: world.ObserverRectangle, Width: 8, Height: 2, Hysteresis: 2, MaxEntities: 4, Enabled: true,
	}
	cursor, err := space.NewDebugObserver(ctx, world.ObserverAnchor{}, config, func(world.EntityInspection) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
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
	initial, err := cursor.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	query := v1.DebugObserverQuery{World: "diagnostic", Space: "map", Observer: initial.ID}
	assertMembers := func(want ...foundation.EntityID) {
		t.Helper()
		page, err := client.DebugObservers(ctx, query)
		var expected []string
		for _, id := range want {
			expected = append(expected, strconv.FormatUint(uint64(id), 10))
		}
		if err != nil || page.Observer == nil || page.Observer.Revision != 1 ||
			page.Observer.Effective.Width != 8 || page.Observer.Effective.Height != 2 ||
			page.Observer.Effective.Hysteresis != 2 || !slices.Equal(page.Observer.Membership, expected) {
			t.Fatalf("Management rectangle sample %+v, want IDs %v: %v", page.Observer, expected, err)
		}
	}
	moveAndSample := func(id foundation.EntityID, x, y float64) {
		t.Helper()
		err := space.Apply(ctx, entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: x, Y: y}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cursor.Sample(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	assertMembers(member)
	moveAndSample(member, 6, 3) // Existing member stays at the closed outer corner. The colocated candidate never entered.
	assertMembers(member)
	moveAndSample(member, 6, 3.25) // Outside the height only.
	assertMembers()
	moveAndSample(candidate, 4, 1)
	assertMembers(candidate)
	moveAndSample(candidate, 6.25, 3) // Outside the width only, with height still on the closed boundary.
	assertMembers()

	history, err := client.Events(ctx, v1.EventQuery{World: query.World, Space: query.Space, Limit: 32, DebugObserverID: query.Observer})
	if err != nil {
		t.Fatal(err)
	}
	var changes []v1.Event
	for _, event := range history.Events {
		if event.Type == runtimeevents.AOIEntered || event.Type == runtimeevents.AOILeft {
			changes = append(changes, event)
		}
	}
	if len(changes) != 4 {
		t.Fatalf("expected two enters and two leaves, got %+v", changes)
	}
	for i, expected := range []struct {
		kind string
		id   foundation.EntityID
	}{{runtimeevents.AOIEntered, member}, {runtimeevents.AOILeft, member},
		{runtimeevents.AOIEntered, candidate}, {runtimeevents.AOILeft, candidate}} {
		got := changes[i]
		if got.Type != expected.kind || got.EntityID != expected.id || got.EventOrigin != v1.NativeRuntimeEvent {
			t.Fatalf("unexpected native rectangle transition %d: %+v, expected %+v", i, got, expected)
		}
	}
}
