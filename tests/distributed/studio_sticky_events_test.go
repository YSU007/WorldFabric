package distributed_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStudioManagementCapturesStickySpatialMovement(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	address := authorityAddresses(t, 1)[0]
	c.eastProcess.stop()
	c.eastProcess = c.startWorkerAtStore("east-spatial-events", "east", c.store, "-management-listen", address)
	client, err := v1.NewClient("http://"+address, c.client)
	if err != nil {
		t.Fatal(err)
	}
	var capabilities v1.Capabilities
	waitFor(t, c.ctx, "durable sticky Management capabilities", func(ctx context.Context) error {
		caps, err := client.Capabilities(ctx)
		if err != nil {
			return err
		}
		if len(caps.Spaces) != 1 || !slices.Contains(caps.EventTypes, "spatial.cell.changed") {
			return fmt.Errorf("unexpected spatial capabilities: %v", caps.EventTypes)
		}
		capabilities = caps
		return nil
	})
	initial := c.spawn(c.east, "sticky-spatial-event", 8)
	move := moveRequest("sticky-space-crossing", initial.Entity, -7)
	for range 2 {
		requireAuthority(t, c.awaitCommand(c.west, move), initial.Entity, "east", initial.Epoch)
	}
	worldID, space := capabilities.WorldID, capabilities.Spaces[0].ID
	state, err := client.Entity(c.ctx, worldID, space, initial.Entity)
	if err != nil || state.Position.X != -7 || state.SpatialCell != "west" ||
		state.AuthorityCell != "east" || state.Epoch != initial.Epoch {
		t.Fatalf("unexpected durable sticky membership: %+v %v", state, err)
	}
	receipt, err := client.Receipt(c.ctx, worldID, space, initial.Entity, move.ID)
	if err != nil || !receipt.Found || receipt.Epoch != initial.Epoch {
		t.Fatalf("missing canonical sticky command receipt: %+v %v", receipt, err)
	}
	query := v1.EventQuery{World: worldID, Space: space, Worker: "east", Entity: initial.Entity, CommandID: move.ID,
		Type: "spatial.cell.changed"}
	page, err := client.Events(c.ctx, query)
	if err != nil || page.More || len(page.Gap) != 0 || len(page.Events) != 1 {
		t.Fatalf("expected one spatial crossing across the rerun: %+v %v", page, err)
	}
	spatial := page.Events[0]
	proof, ok := spatial.Payload.(map[string]any)
	if !ok || spatial.EventOrigin != v1.NativeRuntimeEvent || spatial.Epoch != initial.Epoch || spatial.MigrationID != "" ||
		spatial.WorkerID != "east" || spatial.CellID != "west" || spatial.StateVersion != receipt.Version ||
		proof["previousCell"] != "east" || proof["targetCell"] != "west" || proof["authorityCell"] != "east" ||
		proof["revision"] != strconv.FormatInt(receipt.Revision, 10) {
		t.Fatalf("sticky crossing event did not preserve distinct spatial and authority facts: %+v", spatial)
	}
	query.Type = "authority.handoff.stage"
	if authority, err := client.Events(c.ctx, query); err != nil || len(authority.Events) != 0 {
		t.Fatalf("sticky crossing unexpectedly generated a migration: %+v %v", authority, err)
	}
}
