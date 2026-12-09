package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/standard"
)

func TestWfctlListsDebugObserversForRuntimeTarget(t *testing.T) {
	ctx := context.Background()
	runner := standard.New(ctx)
	t.Cleanup(runner.Stop)
	state, err := runner.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	_, backend := runner.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	scoped := v1.ControlScope{InstanceID: caps.InstanceID, WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID}
	manager, ok := backend.(v1.DebugObserverControlBackend)
	if !ok {
		t.Fatal("Runtime Debug Observer controls unavailable")
	}
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 2, MaxEntities: 4, Enabled: true}
	var expected []string
	for i, target := range []foundation.EntityID{state.Actor, state.Target, state.Actor} {
		result, err := manager.ManageDebugObserver(ctx, scoped, v1.DebugObserverCommand{
			Action: v1.ObserverCreate, RequestID: "cli-observer-" + strconv.Itoa(i), Target: target, Configuration: &config,
		})
		if err != nil {
			t.Fatal(err)
		}
		if target == state.Actor {
			expected = append(expected, strconv.FormatUint(result.ID, 10))
		}
	}
	server := httptest.NewServer(v1.Handler(backend))
	t.Cleanup(server.Close)
	var output, errors bytes.Buffer
	args := []string{"observers", "list", "-runtime", server.URL, "-entity", strconv.FormatUint(uint64(state.Actor), 10)}
	if code := run(ctx, args, &output, &errors); code != 0 {
		t.Fatalf("wfctl observer list exited %d: %s", code, &errors)
	}
	var page v1.DebugObserverResult
	if err := json.Unmarshal(output.Bytes(), &page); err != nil || page.Target != state.Actor ||
		page.InstanceID != scoped.InstanceID || !slices.Equal(page.IDs, expected) {
		t.Fatalf("expected the two real Observer IDs %v, got %s (%v)", expected, &output, err)
	}
}
