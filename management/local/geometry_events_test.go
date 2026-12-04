package local_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestLocalGeometryEventCountsSpatialAndAuthorityChangesSeparately(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ownership world.OwnershipPolicy
		authority string
		cell      foundation.CellID
	}{
		{name: "coupled", authority: "1", cell: "east"},
		{name: "sticky", ownership: world.StickyOwnership{}, authority: "0", cell: "base"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			bounds := foundation.Bounds{Min: foundation.Vec2{X: -8, Y: -8}, Max: foundation.Vec2{X: 8, Y: 8}}
			kernel, err := world.New(world.Config{ID: "geometry", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
				ID: "space", Cell: "base", Bounds: bounds, ChunkSize: 2, IndexSize: 1,
				TickInterval: time.Second, EventLimit: 8, OwnershipPolicy: tc.ownership,
			}}})
			if err != nil {
				t.Fatal(err)
			}
			space, _ := kernel.Space("space")
			if _, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: foundation.Vec2{X: -2}}); err != nil {
				t.Fatal(err)
			}
			right, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: foundation.Vec2{X: 2}})
			if err != nil {
				t.Fatal(err)
			}
			plan := world.TopologyPlan{ID: "split", ExpectedVersion: 1, Cells: []partition.Cell{
				{ID: "base", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
				{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
			}}
			committed, err := space.ApplyTopology(ctx, plan)
			if err != nil || committed.Version != 2 {
				t.Fatalf("split failed: %+v, %v", committed, err)
			}
			if replay, err := space.ApplyTopology(ctx, plan); err != nil || replay.Version != committed.Version {
				t.Fatalf("split receipt failed: %+v, %v", replay, err)
			}
			plan.ID = "stale"
			if _, err := space.ApplyTopology(ctx, plan); !errors.Is(err, world.ErrTopologyConflict) {
				t.Fatalf("expected a stale topology rejection: %v", err)
			}
			plan.ID, plan.ExpectedVersion = "same-layout", committed.Version
			if noOp, err := space.ApplyTopology(ctx, plan); err != nil || noOp.Version != committed.Version {
				t.Fatalf("same geometry changed the version: %+v, %v", noOp, err)
			}
			backend, err := local.New(kernel, "")
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(v1.Handler(backend))
			defer server.Close()
			api, err := v1.NewClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			caps, err := api.Capabilities(ctx)
			if err != nil || !slices.Contains(caps.EventTypes, runtimeevents.GeometryPublished) {
				t.Fatalf("topology event unavailable: %+v %v", caps, err)
			}
			entity, err := api.Entity(ctx, caps.WorldID, "space", right)
			if err != nil || entity.SpatialCell != "east" || entity.AuthorityCell != tc.cell {
				t.Fatalf("topology did not commit the expected entity placement: %+v %v", entity, err)
			}
			page, err := api.Events(ctx, v1.EventQuery{World: caps.WorldID, Space: "space", Type: runtimeevents.GeometryPublished})
			if err != nil || len(page.Events) != 1 {
				t.Fatalf("topology published multiple times or is missing: %+v %v", page, err)
			}
			event := page.Events[0]
			payload, _ := event.Payload.(map[string]any)
			if event.CorrelationID != "split" || event.TopologyVersion != committed.Version || event.LogicalTick == nil ||
				event.EventOrigin != v1.NativeRuntimeEvent || payload["previousTopologyVersion"] != strconv.FormatUint(plan.ExpectedVersion-1, 10) ||
				payload["spatialReassignments"] != "1" || payload["authorityReassignments"] != tc.authority ||
				payload["revision"] != nil || payload["rewrittenRecords"] != nil {
				t.Fatalf("topology event doesn't match native committed state: %+v", event)
			}
		})
	}
}
