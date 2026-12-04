package local_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestLocalManagementReportsProfileCommandReceipts(t *testing.T) {
	ctx := context.Background()
	kernel, err := world.New(world.Config{ID: "command-world", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "origin", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 2, IndexSize: 1, EventLimit: 8, TickInterval: time.Second,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	plain, err := backend.Capabilities(ctx)
	if err != nil || slices.Contains(plain.EventTypes, "command.accepted") {
		t.Fatalf("bare Space advertised a Profile command source: %+v %v", plain.EventTypes, err)
	}
	space, _ := kernel.Space("space")
	runtime, err := profile.NewLocal(space, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	spawn := func() foundation.EntityID {
		t.Helper()
		id, err := runtime.Spawn(ctx, entity.Spec{Kind: "actor"})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	actor, target := spawn(), spawn()
	move := entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}
	if err := runtime.Apply(ctx, "move", move); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Apply(ctx, "move", move); err != nil {
		t.Fatal(err)
	}
	move.Vector.X = 2
	if err := runtime.Apply(ctx, "move", move); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("expected command identity conflict: %v", err)
	}
	_, anchor, err := runtime.ObserveCommandSource(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	write := entity.ConditionedCommand{Source: anchor, Command: entity.Command{
		Target: target, Kind: entity.SetComponent, Key: "flag", ExpectedViewVersion: 1,
		Component: entity.Component{Public: true, Data: []byte("active")},
	}}
	if err := runtime.ApplyConditioned(ctx, "conditioned", write); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Apply(ctx, "move-source", move); err != nil {
		t.Fatal(err)
	}
	if err := runtime.ApplyConditioned(ctx, "conditioned", write); err != nil {
		t.Fatal(err)
	}
	if err := runtime.ApplyConditioned(ctx, "stale-source", write); !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("expected stale source rejection: %v", err)
	}
	view, err := runtime.View(ctx, target)
	if err != nil || view.Version != 2 || string(view.Components["flag"]) != "active" {
		t.Fatalf("observed state differs after replay: %+v %v", view, err)
	}

	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	api, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := api.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id     string
		target foundation.EntityID
		kinds  []string
		reason string
	}{
		{"move", actor, []string{"command.accepted", "command.committed", "command.accepted", "command.replayed", "command.rejected"}, "operation_conflict"},
		{"conditioned", target, []string{"command.accepted", "command.committed", "command.accepted", "command.replayed"}, "in_process_receipt"},
		{"stale-source", target, []string{"command.accepted", "command.rejected"}, "version_conflict"},
	} {
		page, err := api.Events(ctx, v1.EventQuery{World: caps.WorldID, Space: "space", CommandID: tc.id, Entity: tc.target})
		if err != nil || len(page.Gap) != 0 {
			t.Fatalf("failed to read native %s events: %+v %v", tc.id, page, err)
		}
		var seen []string
		for _, event := range page.Events {
			seen = append(seen, event.Type)
			if !slices.Contains(caps.EventTypes, event.Type) || event.SourceID != "local" ||
				event.CommandID != tc.id || event.EntityID != tc.target || event.InstanceID != caps.InstanceID ||
				event.EventOrigin != v1.NativeRuntimeEvent || event.Timestamp.IsZero() || event.LogicalTick != nil {
				t.Fatalf("unexpected event provenance: %+v", event)
			}
		}
		if !slices.Equal(seen, tc.kinds) {
			t.Fatalf("%s native event sequence was %v, expected %v", tc.id, seen, tc.kinds)
		}
		last := page.Events[len(page.Events)-1]
		payload, _ := last.Payload.(map[string]any)
		if payload["reason"] != tc.reason || payload["revision"] != nil {
			t.Fatalf("local event did not describe its actual decision: %+v", last)
		}
	}
}

func TestLocalManagementCorrelatesTimerAdmissionReplacementAndExecution(t *testing.T) {
	ctx := context.Background()
	const shared = "shared-id"
	const next = "replace-plan"
	start := time.Unix(0, 0).UTC()
	kernel, err := world.New(world.Config{ID: "timer-world", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "origin", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 2, IndexSize: 1, EventLimit: 8, TickInterval: time.Second,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	runtime, err := profile.NewLocal(space, start)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := runtime.Spawn(ctx, entity.Spec{Kind: "actor"})
	if err != nil {
		t.Fatal(err)
	}
	patch := func(key string) entity.Command {
		return entity.Command{Target: actor, Kind: entity.SetComponent, Key: key,
			Component: entity.Component{Public: true, Data: []byte("written")}}
	}
	if err := runtime.Apply(ctx, shared, patch("apply")); err != nil {
		t.Fatal(err)
	}
	at := start.Add(2 * time.Second)
	if err := runtime.Schedule(ctx, shared, at, patch("scheduled")); err != nil {
		t.Fatal(err)
	}
	plan := simulation.Plan{ID: shared, Group: "tasks", Command: patch("old-plan"), Timers: []simulation.TimedCommand{
		{At: start.Add(5 * time.Second), Command: patch("must-not-fire")},
	}}
	if err := runtime.SubmitPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	replacement := simulation.Plan{ID: next, Group: plan.Group, Command: patch("plan"), Timers: []simulation.TimedCommand{
		{At: start.Add(time.Second), Command: patch("plan-fired")},
	}}
	if err := runtime.SubmitPlan(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	if err := runtime.SubmitPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Schedule(ctx, "invalid", start, patch("invalid")); !errors.Is(err, simulation.ErrDeadline) {
		t.Fatalf("expected a rejected timer deadline: %v", err)
	}
	stale := patch("stale")
	stale.ExpectedVersion = 1
	if err := runtime.Schedule(ctx, "stale", start.Add(3*time.Second), stale); err != nil {
		t.Fatal(err)
	}
	for tick := range 6 {
		err := runtime.Advance(ctx)
		if tick == 2 {
			if !errors.Is(err, entity.ErrVersionConflict) {
				t.Fatalf("expected timer validation to fail at execution: %v", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if err := runtime.Schedule(ctx, shared, at, patch("scheduled")); err != nil {
		t.Fatal(err)
	}

	backend, err := local.New(kernel, "timers")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	api, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	detail, err := api.Entity(ctx, kernel.ID(), "space", actor)
	if err != nil || string(detail.Components["plan-fired"]) != "written" || string(detail.Components["scheduled"]) != "written" ||
		len(detail.Components["must-not-fire"]) != 0 || len(detail.Components["invalid"]) != 0 || len(detail.Components["stale"]) != 0 ||
		detail.Timers == nil || len(*detail.Timers) != 0 {
		t.Fatalf("authoritative outcome differs from timer lifecycle: %+v %v", detail, err)
	}

	events := func(id, correlation string) []v1.Event {
		t.Helper()
		page, err := api.Events(ctx, v1.EventQuery{World: kernel.ID(), Space: "space", Entity: actor, CommandID: id, CorrelationID: correlation})
		if err != nil || len(page.Gap) != 0 {
			t.Fatalf("could not query timer operation %s %s: %+v %v", id, correlation, page, err)
		}
		return page.Events
	}
	type operation struct {
		scope, kind, outcome string
	}
	observed := func(id string) []operation {
		t.Helper()
		var operations []operation
		for _, event := range events(id, "") {
			payload, _ := event.Payload.(map[string]any)
			scope, _ := payload["operationScope"].(string)
			outcome, _ := payload["outcome"].(string)
			if event.SourceID != "local" || event.EventOrigin != v1.NativeRuntimeEvent ||
				event.EntityID != actor || event.CommandID != id || scope == "" {
				t.Fatalf("event is missing native timer provenance: %+v", event)
			}
			operations = append(operations, operation{scope, event.Type, outcome})
		}
		return operations
	}
	if got, want := observed(shared), []operation{
		{"apply", "command.accepted", ""}, {"apply", "command.committed", "applied"},
		{"schedule", "command.accepted", ""}, {"schedule", "timer.scheduled", ""}, {"schedule", "command.committed", "scheduled"},
		{"plan", "command.accepted", ""}, {"plan", "timer.scheduled", ""}, {"plan", "command.committed", "applied"},
		{"plan", "timer.cancelled", ""}, {"plan", "command.accepted", ""}, {"plan", "command.replayed", "replayed"},
		{"schedule", "timer.fired", "applied"}, {"schedule", "command.accepted", ""}, {"schedule", "command.replayed", "replayed"},
	}; !slices.Equal(got, want) {
		t.Fatalf("reused ID crossed operation scopes: got %+v, want %+v", got, want)
	}
	if got, want := observed(next), []operation{
		{"plan", "command.accepted", ""}, {"plan", "timer.scheduled", ""}, {"plan", "command.committed", "applied"},
		{"plan", "timer.fired", "applied"},
	}; !slices.Equal(got, want) {
		t.Fatalf("replacement plan has invalid events: got %+v, want %+v", got, want)
	}
	if got, want := observed("stale"), []operation{
		{"schedule", "command.accepted", ""}, {"schedule", "timer.scheduled", ""}, {"schedule", "command.committed", "scheduled"},
		{"schedule", "timer.failed", "rejected"},
	}; !slices.Equal(got, want) {
		t.Fatalf("failed schedule has invalid events: got %+v, want %+v", got, want)
	}
	cancelled := events(shared, next)
	old := events(shared, "")[6]
	if len(cancelled) != 1 || cancelled[0].Type != "timer.cancelled" || cancelled[0].CorrelationID != next ||
		cancelled[0].Payload.(map[string]any)["timerId"] != old.Payload.(map[string]any)["timerId"] {
		t.Fatalf("old timer not correlated with the replacement: %+v", cancelled)
	}
	invalid := events("invalid", "")
	if len(invalid) != 2 || invalid[1].Type != "command.rejected" ||
		invalid[1].Payload.(map[string]any)["reason"] != "invalid_timer_deadline" {
		t.Fatalf("schedule rejection has no real reason: %+v", invalid)
	}
}
