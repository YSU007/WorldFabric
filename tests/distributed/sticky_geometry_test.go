package distributed_test

import (
	"bytes"
	"encoding/base64"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyBoundaryKeepsAuthorityAndRefreshesSpatialRouting(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership, config.DurableStickyGeometry = true, true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.MemberLeaseTTL = testedMemberLease
		config.AdminToken = "sticky-boundary-fixture-admin"
	})
	const revertID = "native-sticky-boundary-revert"
	lostAck := startEtcdPutGate(t, c.store, geometryReceiptSuffix(revertID), 0, true)
	c.eastProcess.stop()
	managementAddress := authorityAddresses(t, 1)[0]
	c.eastProcess = c.startWorkerAtStore("sticky-geometry-observed-east", "east", lostAck.endpoint, "-management-listen", managementAddress)
	api, err := v1.NewClient("http://"+managementAddress, c.client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := api.Capabilities(c.ctx)
	if err != nil || !slices.Contains(caps.EventTypes, runtimeevents.GeometryPublished) {
		t.Fatalf("native geometry not advertised for Sticky: %v %v", caps.EventTypes, err)
	}
	kv, store := failoverStore(t, c.config, []string{c.store})
	const anchoredKind, x = "sticky-boundary-anchored", -8.
	original := c.spawn(c.west, anchoredKind, x)
	requireAuthority(t, c.awaitCommand(c.east, haCommand(original.Entity, "pre-boundary", "checkpoint", "retained")),
		original.Entity, original.Node, original.Epoch)
	timer := mesh.TimerRequest{ID: "boundary-pending", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(original.Entity, "", "arrival", "later").Command}
	if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	before, oldPlacement, err := store.GetActivePlacement(c.ctx, original.Entity)
	if err != nil || oldPlacement.Cell != "west" || len(before.Timers) != 1 {
		t.Fatalf("capture original stable authority and pending timer: %+v %+v %v", before, oldPlacement, err)
	}
	initial := c.topology(c.west)
	if !initial.StickyOwnership {
		t.Fatal("sticky geometry did not advertise sticky ownership")
	}
	namespace := authority.Namespace(c.config.World, c.config.Space)
	modeKey := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/placement-mode"
	mode, found, err := kv.Get(c.ctx, modeKey)
	if err != nil || !found || mode.Revision != oldPlacement.TopologyRevision {
		t.Fatalf("initial mode marker was not paired with the topology: %+v %v", mode, err)
	}

	physical := authorityRegion(x)
	global := mesh.CandidatePageRequest{Bounds: authorityRegion(21), GlobalKind: anchoredKind}
	checkAOI := func() {
		t.Helper()
		var views []entity.View
		if err := c.call(c.ctx, c.east, "/v1/query", physical, &views); err != nil || len(views) != 1 ||
			views[0].ID != original.Entity || views[0].Position != before.State.Position || string(views[0].Components["checkpoint"]) != "retained" {
			t.Fatalf("physical AOI did not contain the single original entity: %+v %v", views, err)
		}
		views = nil
		if err := mesh.Call(c.ctx, c.client, c.east, mesh.CandidateQueryPath, c.config.Secret, global, &views); err != nil ||
			len(views) != 1 || views[0].ID != original.Entity || views[0].Position != before.State.Position {
			t.Fatalf("global selector outside the entity's position: %+v %v", views, err)
		}
	}
	checkAOI()
	pageRequest := mesh.ReplicaPageRequest{ReplicaRequest: mesh.ReplicaRequest{Bounds: physical, TopologyVersion: initial.Version}}
	var oldPage mesh.ObservationPage[mesh.ReplicaChange]
	if err := mesh.Call(c.ctx, c.client, c.west, mesh.ReplicaPagePath, c.config.Secret, pageRequest, &oldPage); err != nil ||
		oldPage.TopologyVersion != initial.Version || len(oldPage.Items) != 1 || oldPage.Items[0].ID != original.Entity {
		t.Fatalf("capture old spatial observation page: %+v %v", oldPage, err)
	}

	grid, err := foundation.LocateGrid(before.State.Position, c.config.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	chunkID := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: grid}
	payload := []byte("terrain at the sticky seam")
	var saved mesh.ChunkWriteResponse
	if err := c.adminCall(c.ctx, c.west, mesh.ChunkWritePath,
		mesh.ChunkWriteRequest{ID: chunkID, Data: payload}, &saved); err != nil {
		t.Fatal(err)
	}
	plan := mesh.TopologyPlan{ID: "native-sticky-boundary", ExpectedVersion: initial.Version, Assignments: slices.Clone(initial.Assignments)}
	for i, a := range plan.Assignments {
		if a.Cell == "west" {
			plan.Assignments[i].Bounds.Max.X = -10
		} else {
			plan.Assignments[i].Bounds.Min.X = -10
		}
	}
	if err := c.call(c.ctx, c.east, "/v3/topology", plan, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("boundary edit accepted a client credential: %v", err)
	}
	published := c.applyPlan(c.east, plan)
	if !published.StickyOwnership || published.Version != initial.Version+1 ||
		published.EffectiveGeometryVersion() != initial.EffectiveGeometryVersion()+1 ||
		published.Bounds != initial.Bounds || !reflect.DeepEqual(published.Assignments, plan.Assignments) {
		t.Fatalf("unexpected sticky boundary result: %+v", published)
	}
	if replayed := c.applyPlan(c.west, plan); !reflect.DeepEqual(replayed, published) {
		t.Fatalf("boundary receipt changed across Workers: %+v", replayed)
	}
	eventScope := v1.EventQuery{World: c.config.World, Space: c.config.Space,
		Type: runtimeevents.GeometryPublished, CorrelationID: plan.ID}
	readRevision := func(id string) int64 {
		t.Helper()
		prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace))
		receipt, found, err := kv.Get(c.ctx, prefix+geometryReceiptSuffix(id))
		if err != nil || !found || receipt.Revision <= 0 {
			t.Fatalf("missing persisted Sticky geometry receipt %s: %t %v", id, found, err)
		}
		topology, found, err := kv.Get(c.ctx, prefix+"/topology")
		if err != nil || !found || topology.Revision != receipt.Revision {
			t.Fatalf("Sticky receipt and topology did not commit together: %+v %t %v", topology, found, err)
		}
		return receipt.Revision
	}
	revision := readRevision(plan.ID)
	eventPage, err := api.Events(c.ctx, eventScope)
	if err != nil || len(eventPage.Events) != 1 {
		t.Fatalf("expected one actual native event: %+v %v", eventPage, err)
	}
	event := eventPage.Events[0]
	eventValues, _ := event.Payload.(map[string]any)
	if event.EventOrigin != v1.NativeRuntimeEvent || event.SourceID == "" || event.WorkerID != "" ||
		event.CorrelationID != plan.ID || event.TopologyVersion != published.Version ||
		eventValues["previousTopologyVersion"] != strconv.FormatUint(initial.Version, 10) ||
		eventValues["revision"] != strconv.FormatInt(revision, 10) || eventValues["rewrittenRecords"] != "0" ||
		eventValues["authorityReassignments"] != "0" || eventValues["spatialReassignments"] != nil {
		t.Fatalf("native Sticky geometry misrepresented the exact committed changes: %+v", event)
	}
	t.Logf("Sticky layout acknowledged at revision %d without authority row writes; in-scope spatial count is unspecified", revision)
	latestMode, found, err := kv.Get(c.ctx, modeKey)
	if err != nil || !found || latestMode.Revision != mode.Revision || !bytes.Equal(latestMode.Data, mode.Data) {
		t.Fatalf("edit changed the mode marker: %+v %v", latestMode, err)
	}
	after, placement, err := store.GetActivePlacement(c.ctx, original.Entity)
	if err != nil || placement.Cell != "east" || placement.TopologyRevision <= oldPlacement.TopologyRevision ||
		placement.GeometryVersion != published.EffectiveGeometryVersion() || !reflect.DeepEqual(after, before) {
		t.Fatalf("boundary publication rewrote canonical entity or misplaced it: %+v %+v %v", after, placement, err)
	}
	checkAOI()

	err = mesh.Call(c.ctx, c.client, c.west, "/internal/v1/replica", c.config.Secret, pageRequest.ReplicaRequest, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old geometry's replica frame was accepted: %v", err)
	}
	err = mesh.Call(c.ctx, c.client, c.west, mesh.ReplicaPagePath, c.config.Secret, pageRequest, nil)
	var status *mesh.HTTPError
	if !errors.As(err, &status) || status.Status != http.StatusConflict || status.Code != "page_stale" {
		t.Fatalf("old geometry's replica page request was accepted: %v", err)
	}
	pageRequest.TopologyVersion = published.Version
	var newPage mesh.ObservationPage[mesh.ReplicaChange]
	if err := mesh.Call(c.ctx, c.client, c.west, mesh.ReplicaPagePath, c.config.Secret, pageRequest, &newPage); err != nil ||
		newPage.TopologyVersion != published.Version || len(newPage.Items) != 1 || newPage.Items[0].ID != original.Entity {
		t.Fatalf("fresh owner projection lacks the original anchored entity: %+v %v", newPage, err)
	}

	grid, err = foundation.LocateGrid(after.State.Position, c.config.ChunkSize)
	if err != nil || grid != chunkID.GridCoord {
		t.Fatalf("entity's ChunkID changed with the Cell seam: %+v %v", grid, err)
	}
	var read mesh.ChunkReadResponse
	if err := c.call(c.ctx, c.east, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: chunkID}, &read); err != nil ||
		read.ID != chunkID || read.Version != saved.Version || !bytes.Equal(read.Data, payload) {
		t.Fatalf("chunk payload or version changed: %+v %v", read, err)
	}

	spec := entity.Spec{Kind: "sticky-new-spawn", Position: before.State.Position}
	if err := c.call(c.ctx, c.west, "/v1/spawn", spec, nil); !httpStatus(err, http.StatusBadRequest) {
		t.Fatalf("old spatial route still admitted new entity: %v", err)
	}
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	id, err := runtime.SpawnKeyed(c.ctx, "sticky-current-layout-spawn", spec)
	if err != nil {
		t.Fatal(err)
	}
	spawned, spawnedPlacement, err := store.GetActivePlacement(c.ctx, id)
	if err != nil || spawned.Authority.Node != "east" || spawned.Authority.Cell != "east" || spawnedPlacement.Cell != "east" {
		t.Fatalf("profile discovery did not use the resized Cell for a new spawn: %+v %+v %v", spawned, spawnedPlacement, err)
	}
	requireAuthority(t, c.awaitCommand(c.east, haCommand(original.Entity, "post-boundary", "continued", "west")),
		original.Entity, original.Node, original.Epoch)

	lostAck.armed.Store(true)
	revert := mesh.TopologyPlan{ID: revertID, ExpectedVersion: published.Version, Assignments: initial.Assignments}
	reverted := c.applyPlan(c.east, revert)
	select {
	case <-lostAck.dropped:
	default:
		t.Fatal("revert returned without actually losing the successful storage acknowledgement")
	}
	if reverted.Version != published.Version+1 || !reflect.DeepEqual(reverted.Assignments, initial.Assignments) ||
		!reflect.DeepEqual(c.applyPlan(c.west, revert), reverted) {
		t.Fatalf("Sticky unknown acknowledgement failed to recover its real durable result: %+v", reverted)
	}
	revision = readRevision(revert.ID)
	eventScope.CorrelationID, eventScope.After = revert.ID, eventPage.Next
	resumed, err := api.Events(c.ctx, eventScope)
	if err != nil || len(resumed.Events) != 0 || !slices.Contains(resumed.Gap, "capture_incomplete") ||
		resumed.Next.Dropped <= eventScope.After.Dropped {
		t.Fatalf("lost acknowledgement was not represented as a capture gap: %+v %v", resumed, err)
	}
	record, physicalOwner, err := store.GetActivePlacement(c.ctx, original.Entity)
	if err != nil || physicalOwner.Cell != "west" || record.Authority.Node != original.Node || record.Authority.Epoch != original.Epoch {
		t.Fatalf("Sticky revert rewrote authority: %+v %+v %v", record, physicalOwner, err)
	}
	t.Logf("Sticky layout committed at revision %d despite acknowledgement loss; native stream reported a capture gap", revision)
}
