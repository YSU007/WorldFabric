package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickyResizeSplitAndDrainedMergePreserveAuthority(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.DurableStickyOwnership, config.DurableStickyGeometry, config.DurableStickyResize = true, true, true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.AdminToken = "sticky-resize-native-admin"
	})
	kv, store := failoverStore(t, c.config, []string{c.store})
	const anchorX, childX, returnedX = -4., -3., -12.
	original := c.spawn(c.west, "sticky-resize-anchor", anchorX)
	checkpoint := haCommand(original.Entity, "sticky-resize-checkpoint", "checkpoint", "retained")
	requireAuthority(t, c.awaitCommand(c.east, checkpoint), original.Entity, "west", original.Epoch)
	before, originalPlacement := resizePlacement(t, c, store, original.Entity)
	initial := c.topology(c.west)
	if !initial.StickyOwnership || originalPlacement.Cell != "west" {
		t.Fatalf("unexpected initial sticky topology or placement: %+v %+v", initial, originalPlacement)
	}
	selection := authorityRegion(anchorX)
	positions := map[foundation.EntityID]float64{original.Entity: anchorX}
	c.awaitTopologyViews(c.east, positions)
	requireStickyResizePage(t, c, c.west, selection, initial.Version, original.Entity)

	grid, err := foundation.LocateGrid(before.State.Position, c.config.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	chunkID := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: grid}
	loadedChunk := mesh.ChunkReadResponse{ID: chunkID}
	writeChunk := func(endpoint string, data []byte) {
		t.Helper()
		var wrote mesh.ChunkWriteResponse
		request := mesh.ChunkWriteRequest{ID: chunkID, Expected: loadedChunk.Version, Data: data}
		if err := c.adminCall(c.ctx, endpoint, mesh.ChunkWritePath, request, &wrote); err != nil ||
			wrote.Version != loadedChunk.Version+1 {
			t.Fatalf("chunk compare-and-set did not advance its independent version: %+v %v", wrote, err)
		}
		loadedChunk.Version, loadedChunk.Data = wrote.Version, data
	}
	checkChunk := func(endpoint string) {
		t.Helper()
		var got mesh.ChunkReadResponse
		if err := c.call(c.ctx, endpoint, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: chunkID}, &got); err != nil ||
			got.ID != loadedChunk.ID || got.Version != loadedChunk.Version || !bytes.Equal(got.Data, loadedChunk.Data) {
			t.Fatalf("chunk at %s did not retain identity, data and version: %+v %v", endpoint, got, err)
		}
	}
	writeChunk(c.west, []byte("terrain before sticky resize"))

	admission := mesh.NodeAddRequest{Node: "middle", Cell: "middle", Zone: "sticky-child-zone"}
	var registered mesh.NodeAdmission
	if err := c.adminCall(c.ctx, c.east, mesh.NodeAddPath, admission, &registered); err != nil ||
		registered.NodeAddRequest != admission || registered.Retired {
		t.Fatalf("could not admit child Worker on a distinct Cell: %+v %v", registered, err)
	}
	endpoint := "http://" + authorityAddresses(t, 1)[0]
	startChild := func(name string) *serviceProcess {
		return startGeometryWorker(c, name, string(admission.Node), endpoint, c.store)
	}
	child := startChild("sticky-resize-child-before-assignment")
	awaitStickyResizeReady(t, c, endpoint, http.StatusServiceUnavailable)
	split := geometrySplitPlan(initial, "sticky-resize-split", -8)
	for i := range split.Assignments {
		if split.Assignments[i].Node == admission.Node {
			split.Assignments[i].Zone = admission.Zone
		}
	}
	if err := c.call(c.ctx, c.west, "/v3/topology", split, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("public client was allowed to split a Cell: %v", err)
	}
	published := c.applyPlan(c.east, split)
	requireStickyResizeTopology(t, initial, published, split)
	awaitStickyResizeReady(t, c, endpoint, http.StatusOK)
	anchor, splitPlacement := resizePlacement(t, c, store, original.Entity)
	if !reflect.DeepEqual(anchor, before) || splitPlacement.Cell != admission.Cell ||
		splitPlacement.GeometryVersion != published.EffectiveGeometryVersion() ||
		splitPlacement.TopologyRevision <= originalPlacement.TopologyRevision {
		t.Fatalf("split rewrote canonical authority or misplaced the anchor: %+v %+v", anchor, splitPlacement)
	}
	for _, ingress := range []string{c.west, c.east, endpoint} {
		c.awaitTopologyViews(ingress, positions)
	}
	checkChunk(endpoint)
	requireStaleStickyResizePage(t, c, c.west, selection, initial.Version)
	requireStickyResizePage(t, c, c.west, selection, published.Version, original.Entity)

	namespace := authority.Namespace(c.config.World, c.config.Space)
	readReceipt := func(id string, wantFound bool) authoritykv.Value {
		t.Helper()
		key := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + geometryReceiptSuffix(id)
		row, found, err := kv.Get(c.ctx, key)
		if err != nil || found != wantFound || (found && (row.Revision <= 0 || len(row.Data) == 0)) {
			t.Fatalf("topology receipt %s found=%t revision=%d: %v", id, found, row.Revision, err)
		}
		return row
	}
	splitReceipt := readReceipt(split.ID, true)
	if replay := c.applyPlan(c.west, split); splitReceipt.Revision != splitPlacement.TopologyRevision ||
		!reflect.DeepEqual(replay, published) ||
		!reflect.DeepEqual(readReceipt(split.ID, true), splitReceipt) {
		t.Fatalf("split retry changed its published topology or immutable receipt: %+v", replay)
	}
	if err := c.call(c.ctx, c.west, "/v1/spawn", entity.Spec{Kind: "stale-spawn", Position: before.State.Position}, nil); !httpStatus(err, http.StatusBadRequest) {
		t.Fatalf("previous spatial route accepted a new spawn after split: %v", err)
	}
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	id, err := runtime.SpawnKeyed(c.ctx, "sticky-resize-routed-spawn",
		entity.Spec{Kind: "sticky-resize-child-entity", Position: foundation.Vec2{X: childX}})
	if err != nil || id <= original.Entity {
		t.Fatalf("live profile routing did not allocate a new child entity: %d %v", id, err)
	}
	timer := mesh.TimerRequest{ID: "sticky-resize-pending", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(id, "", "later", "pending").Command}
	if err := c.call(c.ctx, endpoint, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	firstChild, physicalChild := resizePlacement(t, c, store, id)
	requireAuthority(t, firstChild.Authority, id, admission.Node, 1)
	if physicalChild.Cell != admission.Cell || firstChild.Authority.Cell != admission.Cell || len(firstChild.Timers) != 1 {
		t.Fatalf("new child authority, placement, or timer: %+v %+v", firstChild, physicalChild)
	}
	positions[id] = childX
	c.awaitTopologyViews(c.west, positions)
	writeChunk(endpoint, []byte("terrain independently edited after split"))

	detachNativeWorker(t, child)
	child = startChild("sticky-resize-child-reopened")
	awaitStickyResizeReady(t, c, endpoint, http.StatusOK)
	reopened, reopenedPlacement := resizePlacement(t, c, store, id)
	requireAuthority(t, reopened.Authority, id, admission.Node, firstChild.Authority.Epoch+1)
	if reopened.Authority.Incarnation == firstChild.Authority.Incarnation || reopened.Fencing == firstChild.Fencing ||
		!reflect.DeepEqual(firstChild.State, reopened.State) || !reflect.DeepEqual(firstChild.Timers, reopened.Timers) ||
		physicalChild != reopenedPlacement || !reflect.DeepEqual(c.topology(endpoint), published) {
		t.Fatalf("child reopened the wrong mode or lost durable state: %+v %+v", reopened, reopenedPlacement)
	}
	assertTimerHandoffWriterFenced(t, c.ctx, store, firstChild)
	checkChunk(endpoint)

	// Crossing the seam changes placement while this entity still belongs to
	// the child. Removing the child must be guarded by authority membership.
	walk := c.awaitCommand(c.west, moveRequest("sticky-resize-physically-return", id, returnedX))
	if walk != reopened.Authority {
		t.Fatalf("sticky movement changed child ownership: %+v", walk)
	}
	toOffload, returnedPlacement := resizePlacement(t, c, store, id)
	if returnedPlacement.Cell != "west" || toOffload.State.Position.X != returnedX {
		t.Fatalf("child-owned entity did not return physically west: %+v %+v", toOffload, returnedPlacement)
	}
	positions[id] = returnedX
	c.awaitTopologyViews(c.east, positions)
	merge := mesh.TopologyPlan{ID: "sticky-resize-merge", ExpectedVersion: published.Version, Assignments: initial.Assignments}
	if err := c.adminCall(c.ctx, c.west, "/v3/topology", merge, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("merge removed a Cell that still owned an entity outside its bounds: %v", err)
	}
	readReceipt(merge.ID, false)
	unchanged, unchangedPlacement := resizePlacement(t, c, store, id)
	if !reflect.DeepEqual(c.topology(c.east), published) || !reflect.DeepEqual(unchanged, toOffload) ||
		unchangedPlacement != returnedPlacement {
		t.Fatal("rejected merge changed topology or the undrained owner")
	}

	offload := mesh.AuthorityOffloadRequest{MigrationID: "sticky-resize-explicit-drain", Entity: id,
		SourceEpoch: toOffload.Authority.Epoch, TargetNode: "west", TargetCell: "west"}
	drain := requireNativeOffload(t, c, c.east, offload)
	drained, drainedPlacement := resizePlacement(t, c, store, id)
	if drain.Stage != mesh.OffloadCommitted || drain.Source.Node != admission.Node || drain.Target.Node != "west" ||
		drain.TargetEpoch != toOffload.Authority.Epoch+1 || drained.Authority.Node != "west" ||
		drained.Authority.Epoch != drain.TargetEpoch || drained.Fencing == toOffload.Fencing ||
		!reflect.DeepEqual(drained.State, toOffload.State) || !reflect.DeepEqual(drained.Timers, toOffload.Timers) ||
		drainedPlacement != returnedPlacement {
		t.Fatalf("explicit drain lost authority, location or timers: %+v %+v", drain, drainedPlacement)
	}
	assertTimerHandoffWriterFenced(t, c.ctx, store, toOffload)
	stale := mesh.RoutedCommandV2{Authority: toOffload.Authority, Fencing: toOffload.Fencing,
		Request: haCommand(id, "sticky-resize-stale-child", "forbidden", "must-not-settle")}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/internal/v2/command", c.config.Secret, stale, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("previous child route still writes after offload: %v", err)
	}

	merged := c.applyPlan(c.east, merge)
	requireStickyResizeTopology(t, published, merged, merge)
	mergeReceipt := readReceipt(merge.ID, true)
	if mergeReceipt.Key == splitReceipt.Key || mergeReceipt.Revision <= splitReceipt.Revision {
		t.Fatal("split and merge do not have separate ordered durable receipts")
	}
	awaitStickyResizeReady(t, c, endpoint, http.StatusServiceUnavailable)
	requireStaleStickyResizePage(t, c, c.west, selection, published.Version)
	anchored, mergedPlacement := resizePlacement(t, c, store, original.Entity)
	kept, keptPlacement := resizePlacement(t, c, store, id)
	if !reflect.DeepEqual(anchored, before) || mergedPlacement.Cell != "west" ||
		mergeReceipt.Revision != mergedPlacement.TopologyRevision ||
		mergedPlacement.GeometryVersion != merged.EffectiveGeometryVersion() ||
		kept.Authority != drained.Authority || kept.Fencing != drained.Fencing || !reflect.DeepEqual(kept.State, drained.State) ||
		!reflect.DeepEqual(kept.Timers, drained.Timers) || keptPlacement.Cell != "west" {
		t.Fatalf("merge changed existing authority or durable state: anchor=%+v drained=%+v", anchored.Authority, kept.Authority)
	}
	checkChunk(c.east)
	c.awaitTopologyViews(c.east, positions)

	retire := mesh.NodeRetireRequest{Node: admission.Node}
	if err := c.adminCall(c.ctx, c.east, mesh.NodeRetirePath, retire, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("retirement accepted a still-attached but unassigned Worker: %v", err)
	}
	detachNativeWorker(t, child)
	if _, err := store.Member(c.ctx, admission.Node); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("closed child retained a live membership: %v", err)
	}
	var retired mesh.NodeAdmission
	if err := c.adminCall(c.ctx, c.east, mesh.NodeRetirePath, retire, &retired); err != nil ||
		!retired.Retired || retired.NodeAddRequest != admission {
		t.Fatalf("unassigned child could not retire: %+v %v", retired, err)
	}
	if err := c.adminCall(c.ctx, c.east, mesh.NodeAddPath, admission, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("retired child NodeID was reused: %v", err)
	}

	detachNativeWorker(t, c.westProcess)
	c.westProcess = c.startWorker("sticky-resize-survivor-reopened", "west")
	awaitStickyResizeReady(t, c, c.west, http.StatusOK)
	final, finalPlacement := resizePlacement(t, c, store, id)
	requireAuthority(t, final.Authority, id, "west", drained.Authority.Epoch+1)
	if !reflect.DeepEqual(c.topology(c.west), merged) || final.Authority.Incarnation == drained.Authority.Incarnation ||
		final.Fencing == drained.Fencing || !reflect.DeepEqual(final.State, drained.State) ||
		!reflect.DeepEqual(final.Timers, drained.Timers) || finalPlacement.Cell != "west" {
		t.Fatalf("survivor reopen discarded topology, state, timers or fencing: %+v %+v", final, finalPlacement)
	}
	checkChunk(c.west)
	if firstReplay, lastReplay := c.applyPlan(c.west, split), c.applyPlan(c.west, merge); !reflect.DeepEqual(firstReplay, published) ||
		!reflect.DeepEqual(lastReplay, merged) || !reflect.DeepEqual(c.topology(c.east), merged) ||
		!reflect.DeepEqual(readReceipt(split.ID, true), splitReceipt) || !reflect.DeepEqual(readReceipt(merge.ID, true), mergeReceipt) {
		t.Fatal("replaying either old admin request changed canonical topology or receipts")
	}
	if replay := requireNativeOffload(t, c, c.west, offload); replay != drain {
		t.Fatalf("merge or reopen replaced the independent offload receipt: %+v", replay)
	}
	c.awaitTopologyViews(c.east, positions)
	fresh := c.spawn(c.west, "sticky-resize-new-entity", childX)
	requireAuthority(t, fresh, fresh.Entity, "west", 1)
	if fresh.Entity <= id || fresh.Cell != "west" {
		t.Fatalf("reopened survivor lost allocator progress or merged geometry: %+v", fresh)
	}
	t.Logf("sticky resize geometry %d -> %d -> %d, unchanged anchor revision %d, child authority Epoch %d -> %d -> %d -> %d, chunk version %d",
		initial.EffectiveGeometryVersion(), published.EffectiveGeometryVersion(), merged.EffectiveGeometryVersion(),
		before.Revision, firstChild.Authority.Epoch, reopened.Authority.Epoch, drained.Authority.Epoch,
		final.Authority.Epoch, loadedChunk.Version)
}

func resizePlacement(t *testing.T, c *authorityCluster, store *authority.Store, id foundation.EntityID) (authority.Record, authority.SpatialPlacement) {
	t.Helper()
	row, placement, err := store.GetActivePlacement(c.ctx, id)
	if err != nil || row.Deleted {
		t.Fatalf("read active placement for %d: %+v %v", id, row.Authority, err)
	}
	return row, placement
}

func awaitStickyResizeReady(t *testing.T, c *authorityCluster, endpoint string, expected int) {
	t.Helper()
	waitFor(t, c.ctx, fmt.Sprintf("resize Worker ready status %d", expected), func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/readyz", nil)
		if err != nil {
			return err
		}
		response, err := c.client.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != expected {
			return fmt.Errorf("unexpected readiness status %s", response.Status)
		}
		return nil
	})
}

func requireStickyResizeTopology(t *testing.T, old, current mesh.Topology, plan mesh.TopologyPlan) {
	t.Helper()
	if !current.StickyOwnership || current.Version != old.Version+1 ||
		current.EffectiveGeometryVersion() != old.EffectiveGeometryVersion()+1 || current.Bounds != old.Bounds ||
		len(current.Assignments) != len(plan.Assignments) {
		t.Fatalf("unexpected durable resize topology: %+v", current)
	}
	for _, assignment := range plan.Assignments {
		if !slices.Contains(current.Assignments, assignment) {
			t.Fatalf("resize lost exact assignment %+v: %+v", assignment, current.Assignments)
		}
	}
}

func requireStickyResizePage(t *testing.T, c *authorityCluster, endpoint string, bounds foundation.Bounds, version uint64, id foundation.EntityID) {
	t.Helper()
	pageRequest := mesh.ReplicaPageRequest{ReplicaRequest: mesh.ReplicaRequest{Bounds: bounds, TopologyVersion: version}}
	waitFor(t, c.ctx, "current anchor replica page", func(ctx context.Context) error {
		var page mesh.ObservationPage[mesh.ReplicaChange]
		if err := mesh.Call(ctx, c.client, endpoint, mesh.ReplicaPagePath, c.config.Secret, pageRequest, &page); err != nil {
			return err
		}
		if page.TopologyVersion != version || len(page.Items) != 1 || page.Items[0].ID != id {
			return fmt.Errorf("unexpected replica page %+v", page)
		}
		return nil
	})
}

func requireStaleStickyResizePage(t *testing.T, c *authorityCluster, endpoint string, bounds foundation.Bounds, version uint64) {
	t.Helper()
	page := mesh.ReplicaPageRequest{ReplicaRequest: mesh.ReplicaRequest{Bounds: bounds, TopologyVersion: version}}
	err := mesh.Call(c.ctx, c.client, endpoint, mesh.ReplicaPagePath, c.config.Secret, page, nil)
	var status *mesh.HTTPError
	if !errors.As(err, &status) || status.Status != http.StatusConflict || status.Code != "page_stale" {
		t.Fatalf("replica page admitted the old topology version %d: %v", version, err)
	}
}
