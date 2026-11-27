package distributed_test

import (
	"errors"
	"net/http"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/protocol/mesh"
)

func TestDurableWorldSurvivesCoordinatorHardRestart(t *testing.T) {
	c := startAuthorityCluster(t)
	store := geometryAuthorityStore(c)
	coordinator, err := meshdir.NewClient(c.directory, c.config.Secret, c.client)
	if err != nil {
		t.Fatal(err)
	}
	if members, err := coordinator.Members(c.ctx); err != nil || len(members) != 0 {
		t.Fatalf("durable Workers unexpectedly registered in the optional Coordinator: %+v, %v", members, err)
	}
	// Exercise the independent Coordinator allocator without spawning durable
	// entities through it. Its routes and membership are intentionally volatile.
	legacy := mesh.Member{Node: "west", Cell: "west", Endpoint: c.west, Incarnation: "coordinator-before"}
	legacyIdentity := mesh.Identity{Node: legacy.Node, Incarnation: legacy.Incarnation}
	if err := coordinator.Register(c.ctx, legacy); err != nil {
		t.Fatal(err)
	}
	first, err := coordinator.Allocate(c.ctx, legacyIdentity)
	if err != nil || first.Entity == 0 {
		t.Fatalf("initial Coordinator allocation: %+v, %v", first, err)
	}
	last, err := coordinator.Allocate(c.ctx, legacyIdentity)
	if err != nil || last.Entity != first.Entity+1 {
		t.Fatalf("advance Coordinator high-water mark: %+v, %v", last, err)
	}
	if route, err := coordinator.Resolve(c.ctx, last.Entity); err != nil || route != last {
		t.Fatalf("live Coordinator route: %+v, %v", route, err)
	}

	before := c.spawn(c.west, "coordinator-traveler", -8)
	control := c.spawn(c.east, "coordinator-control", 16)
	members, err := store.Members(c.ctx)
	if err != nil || len(members) != 2 {
		t.Fatalf("durable membership: %+v, %v", members, err)
	}
	controlBefore := failoverRecord(t, c.ctx, store, control.Entity)
	original := moveRequest("before-coordinator-loss", before.Entity, -7)
	if owner := c.awaitCommand(c.west, original); owner != before {
		t.Fatalf("same-cell write changed owner: %+v", owner)
	}
	region := authorityRegion(-7)
	region.Max.X = 9
	c.awaitView(c.east, region, before.Entity, -7, "", "")
	origin := failoverRecord(t, c.ctx, store, before.Entity)
	cross := moveRequest("cross-during-coordinator-loss", before.Entity, 8)
	stale := moveRequest("retired-coordinator-source", before.Entity, -9)
	inspect := func() authority.OperationInspection {
		t.Helper()
		status, err := store.InspectOperations(c.ctx, before.Entity,
			[]string{"command:" + original.ID, "command:" + cross.ID, "command:" + stale.ID})
		if err != nil {
			t.Fatal(err)
		}
		return status
	}
	previous := inspect()
	if origin.Authority != before || origin.Fencing == "" || previous.RecordRevision != origin.Revision ||
		!previous.Receipts[0].Found || previous.Receipts[0].Outcome != authority.Applied ||
		previous.Receipts[0].Revision != origin.Revision || previous.Receipts[1].Found || previous.Receipts[2].Found {
		t.Fatalf("initial canonical state or command receipt: %+v", previous)
	}

	if err := c.dirProcess.command.Process.Kill(); err != nil {
		t.Fatalf("hard kill Coordinator: %v", err)
	}
	<-c.dirProcess.done
	c.client.CloseIdleConnections()
	if c.dirProcess.waitErr == nil || healthy(c.ctx, c.client, c.directory) == nil {
		t.Fatal("Coordinator endpoint or process survived the hard kill")
	}
	if owner := c.awaitCommand(c.east, original); owner != before || !reflect.DeepEqual(inspect(), previous) {
		t.Fatalf("original receipt did not replay unchanged during the outage: %+v", owner)
	}

	moved := c.awaitCommand(c.east, cross)
	requireAuthority(t, moved, before.Entity, "east", before.Epoch+1)
	current := failoverRecord(t, c.ctx, store, before.Entity)
	crossed := inspect()
	if current.Authority != moved || moved.Incarnation != control.Incarnation || current.Fencing == "" ||
		current.Fencing == origin.Fencing || crossed.RecordRevision != current.Revision ||
		crossed.Position != cross.Command.Vector || crossed.Version != previous.Version+1 ||
		crossed.ViewVersion != previous.ViewVersion+1 || crossed.Receipts[0] != previous.Receipts[0] ||
		!crossed.Receipts[1].Found || crossed.Receipts[1].Outcome != authority.Applied ||
		crossed.Receipts[1].Owner != moved.Node || crossed.Receipts[1].Epoch != moved.Epoch ||
		crossed.Receipts[1].Version != crossed.Version || crossed.Receipts[1].ViewVersion != crossed.ViewVersion ||
		crossed.Receipts[1].Revision <= previous.RecordRevision || crossed.Receipts[1].Revision > crossed.RecordRevision ||
		crossed.Receipts[2].Found {
		t.Fatalf("cross-cell mutation did not settle exactly once: %+v", crossed)
	}
	rejected := mesh.RoutedCommandV2{Authority: origin.Authority, Fencing: origin.Fencing, Request: stale}
	if err := mesh.Call(c.ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, rejected, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("previous authority remained writable during the Coordinator outage: %v", err)
	}
	if owner := c.awaitCommand(c.west, original); owner != moved {
		t.Fatalf("replay of a pre-handoff receipt returned stale authority: %+v", owner)
	}
	if owner := c.awaitCommand(c.east, cross); owner != moved || !reflect.DeepEqual(inspect(), crossed) {
		t.Fatalf("replaying after handoff changed canonical state: %+v", owner)
	}
	for _, endpoint := range []string{c.west, c.east} {
		c.awaitView(endpoint, region, before.Entity, 8, "", "")
	}
	for _, member := range members {
		if err := store.CheckMember(c.ctx, mesh.Identity{Node: member.Node, Incarnation: member.Incarnation}); err != nil {
			t.Fatalf("Worker lost its original etcd membership during the outage: %v", err)
		}
	}
	if healthy(c.ctx, c.client, c.directory) == nil {
		t.Fatal("Coordinator endpoint was unexpectedly restored before the outage observations")
	}
	t.Logf("Coordinator absent: original receipt revision %d, cross-cell receipt revision %d, epoch %d -> %d, unique AOI from both Workers",
		previous.Receipts[0].Revision, crossed.Receipts[1].Revision, before.Epoch, moved.Epoch)

	c.startCoordinator("coordinator-restarted")
	if current, err := coordinator.Members(c.ctx); err != nil || len(current) != 0 {
		t.Fatalf("restarted Coordinator retained ephemeral membership: %+v, %v", current, err)
	}
	if _, err := coordinator.Resolve(c.ctx, last.Entity); !errors.Is(err, meshdir.ErrUnavailable) {
		t.Fatalf("restarted Coordinator incorrectly resolved an old allocation: %v", err)
	}
	legacy.Incarnation = "coordinator-after"
	if err := coordinator.Register(c.ctx, legacy); err != nil {
		t.Fatal(err)
	}
	next, err := coordinator.Allocate(c.ctx, mesh.Identity{Node: legacy.Node, Incarnation: legacy.Incarnation})
	if err != nil || next.Entity != last.Entity+1 {
		t.Fatalf("Coordinator high-water mark did not survive: old=%d new=%d err=%v", last.Entity, next.Entity, err)
	}
	if currentMembers, err := store.Members(c.ctx); err != nil || !slices.Equal(currentMembers, members) {
		t.Fatalf("Coordinator restart changed durable Worker membership: before=%+v after=%+v, %v", members, currentMembers, err)
	}
	if controlAfter := failoverRecord(t, c.ctx, store, control.Entity); !reflect.DeepEqual(controlAfter, controlBefore) {
		t.Fatal("unrelated entity or its authority changed when the Coordinator restarted")
	}
	if after := failoverRecord(t, c.ctx, store, before.Entity); after.Authority != current.Authority ||
		after.Fencing != current.Fencing || !reflect.DeepEqual(inspect(), crossed) {
		t.Fatal("restarted Coordinator changed the durable mutation or its authority")
	}
	for _, process := range []*serviceProcess{c.westProcess, c.eastProcess} {
		select {
		case <-process.done:
			t.Fatalf("durable Worker exited during the Coordinator restart: %v", process.waitErr)
		default:
		}
	}
	c.awaitView(c.west, region, before.Entity, 8, "", "")
	t.Logf("Coordinator allocator resumed at %d after %d; both durable Worker incarnations and record fences stayed current", next.Entity, last.Entity)
}
