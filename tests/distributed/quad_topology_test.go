package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

type quadSubject struct {
	position foundation.Vec2
	target   foundation.CellID
}

func TestNativeQuadSplitAndMergeRecoverInterruptedPublication(t *testing.T) {
	const splitID, mergeID = "quad-native-split", "quad-native-merge"
	c := startGeometryCluster(t, func(config *mesh.Config) {
		config.Assignments = []mesh.Assignment{{Cell: "west", Node: "west", Bounds: config.Bounds}}
		config.Standby = []mesh.Standby{{Cell: "east", Node: "east"}, {Cell: "north-west", Node: "north-west"}, {Cell: "north-east", Node: "north-east"}}
	})
	mergeACK := startEtcdPutGate(t, c.store, geometryReceiptSuffix(mergeID), 0, true)
	splitGate := startEtcdPutGate(t, mergeACK.endpoint, geometryReceiptSuffix(splitID), 0, false)
	startGatedGeometryPrimaries(c, splitGate.endpoint)
	addresses := authorityAddresses(t, 2)
	endpoints := map[foundation.CellID]string{
		"west": c.west, "east": c.east, "north-west": "http://" + addresses[0], "north-east": "http://" + addresses[1],
	}
	for _, cell := range []foundation.CellID{"north-west", "north-east"} {
		startGeometryWorker(c, "quad-"+string(cell), string(cell), endpoints[cell], splitGate.endpoint)
	}
	store := geometryAuthorityStore(c)
	members := make(map[foundation.CellID]mesh.Member, len(endpoints))
	for cell, endpoint := range endpoints {
		member, err := store.Member(c.ctx, foundation.NodeID(cell))
		if err != nil || member.Cell != cell || member.Endpoint != endpoint || member.Incarnation == "" {
			t.Fatalf("Worker %s was not registered at %s: %+v, %v", cell, endpoint, member, err)
		}
		members[cell] = member
	}
	initial := c.topology(c.east)
	layout, err := initial.Layout()
	if err != nil || len(initial.Assignments) != 1 {
		t.Fatalf("expected a single, complete Cell: %+v, %v", initial, err)
	}
	cut := foundation.Vec2{X: 3, Y: 5}
	tiles, err := partition.QuadSplit(layout, "west", [3]foundation.CellID{"east", "north-west", "north-east"}, cut)
	if err != nil {
		t.Fatal(err)
	}
	split := mesh.TopologyPlan{ID: splitID, ExpectedVersion: initial.Version}
	for _, tile := range tiles {
		split.Assignments = append(split.Assignments, mesh.Assignment{Cell: tile.ID, Node: foundation.NodeID(tile.ID), Bounds: tile.Bounds})
	}
	const perCell = 32
	cohorts := []quadSubject{
		{position: foundation.Vec2{X: cut.X - 1, Y: cut.Y - 1}, target: "west"},
		{position: foundation.Vec2{X: cut.X, Y: cut.Y - 1}, target: "east"},
		{position: foundation.Vec2{X: cut.X - 1, Y: cut.Y}, target: "north-west"},
		{position: cut, target: "north-east"},
	}
	subjects := make(map[foundation.EntityID]quadSubject, len(cohorts)*perCell)
	representatives := make(map[foundation.CellID]foundation.EntityID, len(cohorts))
	chunkID := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: foundation.GridCoord{}}
	for _, cohort := range cohorts {
		coord, err := foundation.LocateGrid(cohort.position, c.config.ChunkSize)
		if err != nil || coord != chunkID.GridCoord {
			t.Fatalf("four-way cut does not bisect one stable Chunk: %v, %v", coord, err)
		}
		for i := range perCell {
			var created mesh.Authority
			spec := entity.Spec{Kind: string(cohort.target), Position: cohort.position, Components: map[string]entity.Component{
				"public": {Public: true, Data: []byte("quad-public")}, "private": {Data: []byte("quad-private")},
			}}
			if err := c.call(c.ctx, c.west, "/v1/spawn", spec, &created); err != nil {
				t.Fatal(err)
			}
			if _, reused := subjects[created.Entity]; reused || created.Node != "west" || created.Cell != "west" || created.Epoch == 0 {
				t.Fatalf("entity was not created once under the initial authority: %+v", created)
			}
			subjects[created.Entity] = cohort
			if i == 0 {
				representatives[cohort.target] = created.Entity
				at := time.Now().UTC().Add(time.Hour)
				timer := mesh.TimerRequest{ID: "quad-surviving-timer", At: at, Command: haCommand(created.Entity, "", "timer", "preserved").Command}
				if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	var terrain mesh.ChunkWriteResponse
	for _, payload := range [][]byte{[]byte("terrain before edit"), []byte("fixed terrain spans four Cells")} {
		previous := terrain.Version
		if err := c.adminCall(c.ctx, c.west, mesh.ChunkWritePath, mesh.ChunkWriteRequest{ID: chunkID, Expected: previous, Data: payload}, &terrain); err != nil || terrain.Version != previous+1 {
			t.Fatalf("seed terrain with a real version: %+v, %v", terrain, err)
		}
	}
	checkChunk := func() {
		t.Helper()
		for _, endpoint := range endpoints {
			var read mesh.ChunkReadResponse
			if err := c.call(c.ctx, endpoint, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: chunkID}, &read); err != nil ||
				read.ID != chunkID || read.Version != terrain.Version || string(read.Data) != "fixed terrain spans four Cells" {
				t.Fatalf("stable Chunk changed at %s: %+v, %v", endpoint, read, err)
			}
		}
	}
	checkChunk()
	before := readGeometryRecords(t, c.ctx, store, len(subjects))
	for _, id := range representatives {
		if len(before[id].Timers) != 1 || string(before[id].State.Components["private"].Data) != "quad-private" {
			t.Fatalf("fixture did not persist private state and timer: %+v", before[id])
		}
	}
	checkQuadWorldProjections(t, c, members, initial, before)

	splitCtx, cancelSplit := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancelSplit()
	splitDone := dispatchGeometryUntilPublication(c, splitCtx, c.east, split, splitGate)
	progress, err := store.TopologyProgress(c.ctx)
	if err != nil || progress.ID != splitID || progress.Phase != "staging" || progress.Processed != 3*perCell {
		t.Fatalf("expected all destination rows staged behind one publication: %+v, %v", progress, err)
	}
	for _, endpoint := range endpoints {
		if visible := c.topology(endpoint); !reflect.DeepEqual(visible, initial) {
			t.Fatalf("a quadrant became visible before the topology CAS at %s: %+v", endpoint, visible)
		}
	}
	for cell, id := range representatives {
		if _, err := store.GetActive(c.ctx, id); !errors.Is(err, authority.ErrFrozen) && !errors.Is(err, authority.ErrFenced) {
			t.Fatalf("prepared %s entity still has a legal writer before publication: %v", cell, err)
		}
	}
	var unsafeViews []entity.View
	if err := c.call(c.ctx, c.west, "/v1/query", c.config.Bounds, &unsafeViews); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("query published an intermediate geometry: %d views, %v", len(unsafeViews), err)
	}
	staged := readGeometryRecords(t, c.ctx, store, len(subjects))
	checkQuadAuthorityChanges(t, before, staged, subjects, false)
	cancelSplit()
	if result := <-splitDone; !errors.Is(result.err, context.Canceled) {
		t.Fatalf("split admin call was not interrupted before publication: %+v, %v", result.value, result.err)
	}
	splitGate.allow()
	published := awaitGeometryPublication(c, c.ctx, initial, splitID)
	requireGeometryPublication(t, published, initial, splitID, len(cohorts))
	if replay := c.applyPlan(c.east, split); !reflect.DeepEqual(replay, published) {
		t.Fatalf("split replay returned a different publication: %+v vs %+v", replay, published)
	}
	if records := readGeometryRecords(t, c.ctx, store, len(subjects)); !reflect.DeepEqual(records, staged) {
		t.Fatal("split publication or its replay rewrote already staged authority records")
	}
	checkQuadWorldProjections(t, c, members, published, staged)
	checkChunk()
	for cell, id := range representatives {
		if cell != "west" {
			requireGeometryStaleWriter(t, c, c.west, before[id], "quad-old-west")
		}
		current := c.awaitCommand(c.west, haCommand(id, "quad-active-after-split", "active-quadrant", string(cell)))
		if current != staged[id].Authority {
			t.Fatalf("current command did not use %s authority: %+v", cell, current)
		}
	}
	t.Logf("cancelled split request behind publication after %d destination rows; original ChangeID published four quadrants", progress.Processed)

	postCommands := readGeometryRecords(t, c.ctx, store, len(subjects))
	merge := mesh.TopologyPlan{ID: mergeID, ExpectedVersion: published.Version, Assignments: slices.Clone(initial.Assignments)}
	mergeCtx, cancelMerge := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancelMerge()
	mergeResult := dispatchGeometryUntilPublication(c, mergeCtx, c.east, merge, mergeACK)
	select {
	case <-mergeACK.dropped:
	case <-mergeCtx.Done():
		t.Fatalf("did not discard the successful merge publication ACK: %v", mergeCtx.Err())
	}
	if result := <-mergeResult; result.err == nil {
		requireGeometryPublication(t, result.value, published, mergeID, 1)
	} else if !httpStatus(result.err, http.StatusServiceUnavailable) {
		t.Fatalf("unexpected response to the unacknowledged merge: %v", result.err)
	}
	merged := c.applyPlan(c.east, merge)
	requireGeometryPublication(t, merged, published, mergeID, 1)
	if !reflect.DeepEqual(merged.Assignments, initial.Assignments) {
		t.Fatalf("merge failed to restore one full-world Cell: %+v", merged.Assignments)
	}
	after := readGeometryRecords(t, c.ctx, store, len(subjects))
	checkQuadAuthorityChanges(t, postCommands, after, subjects, true)
	for cell, id := range representatives {
		if cell != "west" {
			requireGeometryStaleWriter(t, c, endpoints[cell], postCommands[id], "quad-old-child")
		}
	}
	checkQuadWorldProjections(t, c, members, merged, after)
	checkChunk()
	if _, err := store.TopologyProgress(c.ctx); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("merge left a geometry reservation: %v", err)
	}
	t.Logf("discarded successful merge ACK; replay returned one Cell with all %d entities and unchanged Chunk %v version %d",
		len(after), chunkID.GridCoord, terrain.Version)
}

func checkQuadAuthorityChanges(t *testing.T, before, after map[foundation.EntityID]authority.Record,
	subjects map[foundation.EntityID]quadSubject, merged bool,
) {
	t.Helper()
	for id, subject := range subjects {
		old, row := before[id], after[id]
		target := subject.target
		if merged {
			target = "west"
		}
		if row.Authority.Entity != id || row.Authority.Cell != target || row.Authority.Node != foundation.NodeID(target) || row.State.Position != subject.position {
			t.Fatalf("boundary entity %d was lost or misplaced: target=%s row=%+v", id, target, row)
		}
		if old.Authority.Cell == row.Authority.Cell {
			if row.Authority != old.Authority || row.Fencing != old.Fencing {
				t.Fatalf("stationary owner was incorrectly fenced: before=%+v after=%+v", old, row)
			}
		} else if row.Authority.Epoch != old.Authority.Epoch+1 || row.Fencing == old.Fencing || row.Fencing == "" {
			t.Fatalf("relocated entity lacks the next Epoch or fresh Fence: before=%+v after=%+v", old, row)
		}
		if !reflect.DeepEqual(row.State, old.State) || !reflect.DeepEqual(row.Timers, old.Timers) {
			t.Fatalf("relocation changed entity state or timers: before=%+v after=%+v", old, row)
		}
	}
}

func checkQuadWorldProjections(t *testing.T, c *authorityCluster, members map[foundation.CellID]mesh.Member,
	topology mesh.Topology, rows map[foundation.EntityID]authority.Record,
) {
	t.Helper()
	active := make(map[foundation.CellID]bool, len(topology.Assignments))
	for _, a := range topology.Assignments {
		active[a.Cell] = true
	}
	for cell, member := range members {
		waitFor(t, c.ctx, "exact global and local projections at "+string(cell), func(ctx context.Context) error {
			var views []entity.View
			if err := c.call(ctx, member.Endpoint, "/v1/query", topology.Bounds, &views); err != nil {
				return err
			}
			seen := make(map[foundation.EntityID]bool, len(views))
			for _, view := range views {
				if seen[view.ID] || !matchesQuadPublicView(rows, view) {
					return fmt.Errorf("duplicate, misplaced or leaked entity in global view: %+v", view)
				}
				seen[view.ID] = true
			}
			if len(seen) != len(rows) {
				return fmt.Errorf("global result has %d unique entities, want %d", len(seen), len(rows))
			}
			// Query merges duplicates by EntityID. Inspect each producer's
			// local publication separately so that merge cannot hide two Reals.
			var frame mesh.ReplicaFrame
			err := mesh.Call(ctx, c.client, member.Endpoint, "/internal/v1/replica", c.config.Secret,
				mesh.ReplicaRequest{Bounds: topology.Bounds, TopologyVersion: topology.Version}, &frame)
			if !active[cell] {
				if !httpStatus(err, http.StatusConflict) {
					return fmt.Errorf("inactive Cell published a local Real frame: %v", err)
				}
				return nil
			}
			if err != nil || !frame.Reset {
				return fmt.Errorf("local snapshot was unavailable: %v", err)
			}
			if frame.Generation != member.Incarnation {
				return fmt.Errorf("local frame is from incarnation %q, want %q", frame.Generation, member.Incarnation)
			}
			clear(seen)
			for _, change := range frame.Changes {
				view := change.Replica
				row, known := rows[change.ID]
				if !known || seen[change.ID] || view == nil || view.Owner != cell || row.Authority.Cell != cell || view.Epoch != row.Authority.Epoch ||
					row.Authority.Endpoint != member.Endpoint || row.Authority.Incarnation != member.Incarnation ||
					view.View.ID != change.ID || !matchesQuadPublicView(rows, view.View) {
					return fmt.Errorf("entity %d appeared as an invalid or duplicate Real at %s", change.ID, cell)
				}
				seen[change.ID] = true
			}
			for id, row := range rows {
				if (row.Authority.Cell == cell) != seen[id] {
					return fmt.Errorf("local Cell %s absent or extra entity %d", cell, id)
				}
			}
			return nil
		})
	}
}

func matchesQuadPublicView(rows map[foundation.EntityID]authority.Record, view entity.View) bool {
	row, known := rows[view.ID]
	return known && view.Position == row.State.Position && view.Version == row.State.ViewVersion &&
		string(view.Components["public"]) == "quad-public" && view.Components["private"] == nil
}
