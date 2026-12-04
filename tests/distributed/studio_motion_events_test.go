package distributed_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeDurableMotionEventsIdentifySelectedExactCommit(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	// From this position a legitimate velocity moves inside the same Cell,
	// then a following Tick stops it at the world boundary.
	selected := c.spawn(c.west, "observed-mover", -31.94)
	unselected := c.spawn(c.west, "unobserved-mover", -31.94)
	c.westProcess.stop()
	address := authorityAddresses(t, 1)[0]
	c.startWorkerAtStore("west-motion-events", "west", c.store, "-management-listen", address,
		"-management-motion-entities", strconv.FormatUint(uint64(selected.Entity), 10), "-management-traces")
	api, err := v1.NewClient("http://"+address, c.client)
	if err != nil {
		t.Fatal(err)
	}
	world, space := c.config.World, c.config.Space
	cap, err := api.Capabilities(c.ctx)
	if err != nil || !slices.Contains(cap.Queries, v1.MotionEntityEventsQuery) {
		t.Fatalf("selected motion capability: %+v %v", cap, err)
	}
	_, store := failoverStore(t, c.config, []string{c.store})
	for i, row := range []mesh.Authority{selected, unselected} {
		c.awaitCommand(c.west, mesh.CommandRequest{ID: fmt.Sprintf("motion-event-fixture-%d", i), Command: entity.Command{
			Target: row.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1},
		}})
	}
	finished := make(map[foundation.EntityID]authority.Record)
	waitFor(t, c.ctx, "two real movers stop within their Cells", func(ctx context.Context) error {
		for _, row := range []mesh.Authority{selected, unselected} {
			actual, placement, err := store.GetActivePlacement(ctx, row.Entity)
			if err != nil {
				return err
			}
			if !(actual.State.Position.X < -31.94) || actual.State.Velocity != (foundation.Vec2{}) || placement.Cell != "west" {
				return fmt.Errorf("waiting for same-Cell move and stop for %d", row.Entity)
			}
			finished[row.Entity] = actual
		}
		return nil
	})
	var matched v1.Event
	waitFor(t, c.ctx, "native events carry the exact persisted stopped version", func(ctx context.Context) error {
		page, err := api.Events(ctx, v1.EventQuery{World: world, Space: space, Type: runtimeevents.EntityChanged,
			Entity: selected.Entity, Limit: v1.MaxEventPage})
		if err != nil {
			return err
		}
		want := finished[selected.Entity]
		captured := 0
		for _, event := range page.Events {
			payload, ok := event.Payload.(map[string]any)
			if !ok || payload["reason"] != "durable_motion" {
				continue
			}
			captured++
			if event.StateVersion != want.State.Version {
				continue
			}
			if payload["revision"] != strconv.FormatInt(want.Revision, 10) ||
				payload["previousStateVersion"] != strconv.FormatUint(uint64(want.State.Version-1), 10) ||
				payload["viewVersion"] != strconv.FormatUint(uint64(want.State.ViewVersion), 10) ||
				payload["authorityCell"] != "west" || payload["authority"] != "west" ||
				event.CellID != "west" || event.WorkerID != "west" || event.Epoch != want.Authority.Epoch ||
				event.InstanceID != cap.InstanceID || event.EventOrigin != v1.NativeRuntimeEvent ||
				event.TraceID == "" || event.SpanID == "" || event.CommandID != "" {
				t.Fatalf("native Tick event does not match persistent state and cause: %+v %+v", event, payload)
			}
			matched = event
		}
		if captured != 2 || matched.ID == "" {
			return fmt.Errorf("waiting for exactly two native commits, found %d", captured)
		}
		return nil
	})
	without, err := api.Events(c.ctx, v1.EventQuery{World: world, Space: space, Type: runtimeevents.EntityChanged,
		Entity: unselected.Entity, Limit: v1.MaxEventPage})
	if err != nil || len(without.Events) == 0 {
		t.Fatalf("ordinary command state change vanished for an unselected entity: %+v %v", without, err)
	}
	for _, event := range without.Events {
		if payload, ok := event.Payload.(map[string]any); ok && payload["reason"] == "durable_motion" {
			t.Fatalf("unselected mover published extra Tick diagnostics: %+v", event)
		}
	}
	trace, err := api.Trace(c.ctx, v1.TraceQuery{World: world, Space: space, TraceID: matched.TraceID})
	if err != nil || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool { return span.ID == matched.SpanID }) {
		t.Fatalf("durable Tick correlation does not resolve to a retained span: %+v %v", trace, err)
	}

	if os.Getenv("WF_STUDIO_MOTION_ENTITY_BROWSER") == "1" {
		runStudioMotionBrowser(c, []string{address}, "shows a selected native durable motion commit",
			"WF_STUDIO_MOTION_ENTITY="+strconv.FormatUint(uint64(selected.Entity), 10),
			"WF_STUDIO_MOTION_EVENT="+matched.ID, "WF_STUDIO_MOTION_TRACE="+matched.TraceID,
			"WF_STUDIO_MOTION_VERSION="+strconv.FormatUint(uint64(matched.StateVersion), 10))
	}
}
