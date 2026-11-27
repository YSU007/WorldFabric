package distributed_test

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeChunkAlignedBoundaryMovesFenceCompetingPlans(t *testing.T) {
	const rightID, leftID = "boundary-move-right", "boundary-move-left"
	var competing *etcdPutGate
	c := startAuthorityClusterWithWestStore(t, func(endpoint string) string {
		competing = startEtcdPutGate(t, endpoint, geometryReceiptSuffix(leftID), 0, false)
		return competing.endpoint
	}, func(config *mesh.Config) {
		config.AdminToken = "tests-boundary-admin"
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	store := geometryAuthorityStore(c)
	initial := c.topology(c.west)
	rightPlan, rightEdge := chunkBoundaryPlan(t, initial, rightID, 6, c.config.ChunkSize)
	staleLeft, leftEdge := chunkBoundaryPlan(t, initial, leftID, -6, c.config.ChunkSize)
	if rightEdge != 8 || leftEdge != -8 {
		t.Fatalf("unexpected snapped cuts: left %g, right %g", leftEdge, rightEdge)
	}
	positions := make(map[foundation.EntityID]float64)
	var returning foundation.EntityID
	for _, x := range []float64{-16, -8.25, -8, -.25, 0, 7.75, 8, 16} {
		endpoint := c.east
		if x < 0 {
			endpoint = c.west
		}
		spawned := c.spawn(endpoint, fmt.Sprintf("boundary-%g", x), x)
		positions[spawned.Entity] = x
		if x == 0 {
			returning = spawned.Entity
		}
	}
	before := readGeometryRecords(t, c.ctx, store, len(positions))
	chunks := map[world.ChunkID]mesh.ChunkReadResponse{}
	for _, column := range []int64{-1, 0} {
		id := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: foundation.GridCoord{X: column}}
		data := []byte(fmt.Sprintf("terrain for fixed column %d", column))
		var created mesh.ChunkWriteResponse
		if err := c.adminCall(c.ctx, c.west, mesh.ChunkWritePath, mesh.ChunkWriteRequest{ID: id, Data: data}, &created); err != nil || created.Version != 1 {
			t.Fatalf("create fixed Chunk %v: %+v, %v", id, created, err)
		}
		chunks[id] = mesh.ChunkReadResponse{ID: id, Data: data, Version: created.Version}
	}
	checkBoundaryPublication(t, c, store, initial, 0, chunks, nil, before, positions)

	// The left proposal samples the initial topology and records. Hold its
	// final etcd transaction until a different Worker publishes right.
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	rejected := dispatchGeometryUntilPublication(c, ctx, c.west, staleLeft, competing)
	right := c.applyPlan(c.east, rightPlan)
	requireGeometryPublication(t, right, initial, rightID, 2)
	afterRight := readGeometryRecords(t, c.ctx, store, len(positions))
	winningState := checkBoundaryPublication(t, c, store, right, rightEdge, chunks, before, afterRight, positions)

	competing.allow()
	if result := <-rejected; !httpStatus(result.err, http.StatusConflict) {
		t.Fatalf("losing topology CAS did not report HTTP 409: %+v, %v", result.value, result.err)
	}
	state, err := store.TopologyState(c.ctx)
	if err != nil || !reflect.DeepEqual(winningState, state) ||
		!reflect.DeepEqual(afterRight, readGeometryRecords(t, c.ctx, store, len(positions))) {
		t.Fatalf("losing transaction left an admission or rewrote records: %+v, %v", state, err)
	}
	requireGeometryStaleWriter(t, c, c.east, before[returning], "old-fence-after-right")

	// Edit a reassigned Chunk at the new ingress. The previous version must
	// remain stale when a different Worker tries to overwrite the shared key.
	id := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: foundation.GridCoord{}}
	updated := mesh.ChunkWriteRequest{ID: id, Expected: chunks[id].Version, Data: []byte("terrain edited between boundary changes")}
	var committed mesh.ChunkWriteResponse
	if err := c.adminCall(c.ctx, c.west, mesh.ChunkWritePath, updated, &committed); err != nil || committed.Version != updated.Expected+1 {
		t.Fatalf("update reassigned Chunk: %+v, %v", committed, err)
	}
	if err := c.adminCall(c.ctx, c.east, mesh.ChunkWritePath, updated, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old Chunk version still accepted at previous ingress: %v", err)
	}
	chunks[id] = mesh.ChunkReadResponse{ID: id, Version: committed.Version, Data: updated.Data}

	// A rejected plan must leave its ChangeID available. Recompute using the
	// newly committed base, submit the same geometry and keep both CellIDs.
	leftPlan, _ := chunkBoundaryPlan(t, right, staleLeft.ID, -6, c.config.ChunkSize)
	if !slices.Equal(leftPlan.Assignments, staleLeft.Assignments) || leftPlan.ExpectedVersion == staleLeft.ExpectedVersion {
		t.Fatal("corrected retry changed the requested geometry or did not refresh its base version")
	}
	left := c.applyPlan(c.west, leftPlan)
	requireGeometryPublication(t, left, right, leftID, 2)
	afterLeft := readGeometryRecords(t, c.ctx, store, len(positions))
	final := checkBoundaryPublication(t, c, store, left, leftEdge, chunks, afterRight, afterLeft, positions)
	if afterLeft[returning].Authority.Epoch != before[returning].Authority.Epoch+2 ||
		afterLeft[returning].Authority.Incarnation != before[returning].Authority.Incarnation {
		t.Fatal("returning entity did not cross the boundary twice under the same live east Worker")
	}
	requireGeometryStaleWriter(t, c, c.west, afterRight[returning], "old-fence-after-left")
	requireGeometryStaleWriter(t, c, c.east, before[returning], "initial-fence-after-return")
	staleFence := mesh.RoutedCommandV2{
		Authority: afterLeft[returning].Authority, Fencing: before[returning].Fencing,
		Request: haCommand(returning, "current-epoch-stale-fence", "forbidden", "stale-fence"),
	}
	if err := mesh.Call(c.ctx, c.client, c.east, "/internal/v2/command", c.config.Secret, staleFence, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("same Worker accepted the old fence with current authority: %v", err)
	}
	if replay := c.applyPlan(c.east, rightPlan); !reflect.DeepEqual(replay, right) {
		t.Fatalf("historical right-plan receipt changed: %+v", replay)
	}
	if replay := c.applyPlan(c.east, leftPlan); !reflect.DeepEqual(replay, left) {
		t.Fatalf("corrected left-plan receipt changed: %+v", replay)
	}
	state, err = store.TopologyState(c.ctx)
	if err != nil || !reflect.DeepEqual(final, state) ||
		!reflect.DeepEqual(afterLeft, readGeometryRecords(t, c.ctx, store, len(positions))) {
		t.Fatalf("receipt replays changed final topology or entity state: %+v, %v", state, err)
	}
	active := c.awaitCommand(c.west, haCommand(returning, "fenced-current-writer", "test-result", "active"))
	if active != afterLeft[returning].Authority {
		t.Fatalf("current command did not reach the returned authority: %+v", active)
	}
	t.Logf("verified chunk-aligned cuts 0 → %g → %g, with topology CAS revisions %d → %d, competing CAS rejected and retried under the same ChangeID",
		rightEdge, leftEdge, winningState.Revision, final.Revision)
}

func chunkBoundaryPlan(t *testing.T, live mesh.Topology, id string, desired, size float64) (mesh.TopologyPlan, float64) {
	t.Helper()
	layout, err := live.Layout()
	if err != nil {
		t.Fatal(err)
	}
	cut, err := partition.ChunkAlignedCut(live.Bounds, partition.AxisX, desired, size)
	if err != nil {
		t.Fatal(err)
	}
	cells, err := partition.MoveBoundary(layout, "west", "east", partition.AxisX, cut)
	if err != nil {
		t.Fatal(err)
	}
	lo, hi := boundaryChunkRange(t, live.Bounds, size)
	edge, err := foundation.LocateGrid(foundation.Vec2{X: cut}, size)
	if err != nil {
		t.Fatal(err)
	}
	aligned, err := partition.NewChunkAligned(live.Bounds, []partition.ChunkAssignment{
		{Cell: "west", Min: lo, Max: foundation.GridCoord{X: edge.X, Y: hi.Y + 1}},
		{Cell: "east", Min: foundation.GridCoord{X: edge.X, Y: lo.Y}, Max: foundation.GridCoord{X: hi.X + 1, Y: hi.Y + 1}},
	}, size)
	if err != nil || !slices.Equal(cells, aligned.Cells()) {
		t.Fatalf("moved boundary does not match complete Chunk column reassignment: %+v, %v", cells, err)
	}
	plan := mesh.TopologyPlan{ID: id, ExpectedVersion: live.Version, Assignments: slices.Clone(live.Assignments)}
	for i, a := range plan.Assignments {
		if a.Cell != cells[i].ID {
			t.Fatalf("boundary move replaced Cell %s with %s", a.Cell, cells[i].ID)
		}
		plan.Assignments[i].Bounds = cells[i].Bounds
	}
	return plan, cut
}

func boundaryChunkRange(t *testing.T, bounds foundation.Bounds, size float64) (foundation.GridCoord, foundation.GridCoord) {
	t.Helper()
	lo, err := foundation.LocateGrid(bounds.Min, size)
	if err != nil {
		t.Fatal(err)
	}
	hi, err := foundation.LocateGrid(foundation.Vec2{
		X: math.Nextafter(bounds.Max.X, bounds.Min.X), Y: math.Nextafter(bounds.Max.Y, bounds.Min.Y),
	}, size)
	if err != nil {
		t.Fatal(err)
	}
	return lo, hi
}

func checkBoundaryPublication(t *testing.T, c *authorityCluster, store *authority.Store, published mesh.Topology, cut float64,
	chunks map[world.ChunkID]mesh.ChunkReadResponse, previous, records map[foundation.EntityID]authority.Record,
	positions map[foundation.EntityID]float64,
) authority.TopologyState {
	t.Helper()
	state, err := store.TopologyState(c.ctx)
	if err != nil || !reflect.DeepEqual(state.Topology, published) || len(state.FrozenCells) != 0 {
		t.Fatalf("etcd did not publish the complete live geometry: %+v, %v", state, err)
	}
	layout, err := published.Layout()
	if err != nil || len(published.Assignments) != 2 {
		t.Fatalf("expected the two stable Cell assignments: %+v, %v", published, err)
	}
	size := c.config.ChunkSize
	lo, hi := boundaryChunkRange(t, published.Bounds, size)
	for x := lo.X; x <= hi.X; x++ {
		want := "west"
		if float64(x)*size >= cut {
			want = "east"
		}
		for y := lo.Y; y <= hi.Y; y++ {
			coord := foundation.GridCoord{X: x, Y: y}
			got, err := partition.ChunkOwner(layout, coord, size)
			if err != nil || got != foundation.CellID(want) {
				t.Fatalf("published Chunk %v is not wholly assigned to %s: %q, %v", coord, want, got, err)
			}
		}
	}
	for id, x := range positions {
		want := foundation.CellID("west")
		if x >= cut {
			want = "east"
		}
		point := foundation.Vec2{X: x}
		local, located := layout.Locate(point)
		row := records[id]
		if !located || local != want || row.State.Position != point ||
			row.Authority.Entity != id || row.Authority.Cell != want || row.Authority.Node != foundation.NodeID(want) || row.Fencing == "" {
			t.Fatalf("entity %d at %g did not use the half-open owner %s: %+v", id, x, want, row.Authority)
		}
		if old, exists := previous[id]; exists {
			if row.Authority.Cell == old.Authority.Cell {
				if !reflect.DeepEqual(row, old) {
					t.Fatalf("boundary move changed untouched row %d", id)
				}
			} else if row.Authority.Epoch != old.Authority.Epoch+1 || row.Fencing == old.Fencing ||
				row.Revision != state.Revision || !reflect.DeepEqual(row.State, old.State) {
				t.Fatalf("row %d did not move with the topology CAS: row revision %d, topology revision %d", id, row.Revision, state.Revision)
			}
		}
	}
	for _, endpoint := range []string{c.west, c.east} {
		if observed := c.topology(endpoint); !reflect.DeepEqual(observed, published) {
			t.Fatalf("Worker at %s sees a different layout: %+v", endpoint, observed)
		}
		c.awaitTopologyViews(endpoint, positions)
		for id, want := range chunks {
			var observed mesh.ChunkReadResponse
			if err := c.call(c.ctx, endpoint, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: id}, &observed); err != nil || !reflect.DeepEqual(observed, want) {
				t.Fatalf("stable Chunk read at %s: %+v, %v", endpoint, observed, err)
			}
		}
	}
	return state
}
