package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

type observedChunkCameraRuntime struct {
	*profilemesh.Runtime
	successfulCoverageReads int
}

func (r *observedChunkCameraRuntime) QueryChunkCandidates(ctx context.Context, bounds foundation.Bounds,
	coverage *interest.ChunkCoverage, globalKind string,
) ([]entity.View, error) {
	views, err := r.Runtime.QueryChunkCandidates(ctx, bounds, coverage, globalKind)
	if err == nil {
		r.successfulCoverageReads++
	}
	return views, err
}

func TestSLGCameraCandidatesAcrossUncommittedCells(t *testing.T) {
	cluster := startAuthorityCluster(t, func(c *mesh.Config) {
		west, middle, east := c.Bounds, c.Bounds, c.Bounds
		west.Max.X, middle.Min.X, middle.Max.X, east.Min.X = -8, -8, 8, 8
		c.Assignments = []mesh.Assignment{
			{Cell: "west", Node: "west", Bounds: west},
			{Cell: "central", Node: "central", Bounds: middle},
			{Cell: "east", Node: "east", Bounds: east},
		}
		c.CacheMaxAge = time.Nanosecond
		c.SimulationMode = simulation.EventDriven
	})
	address := authorityAddresses(t, 1)[0]
	middle := "http://" + address
	middleProcess := startService(t, cluster.work, "slg-central", cluster.world,
		"-mesh", cluster.configPath, "-node", "central", "-listen", address, "-advertise", middle, "-store", cluster.store)
	waitHealthy(t, cluster.ctx, "central", cluster.client, middle, middleProcess)
	runtime, err := profilemesh.New(cluster.config, []string{cluster.west}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.CameraChunkCoverage = true
	config.Bounds, config.ChunkSize = cluster.config.Bounds, cluster.config.ChunkSize
	// Keep the real Worker's timed commands in the future throughout this
	// deterministic observation. The profile clock advances independently.
	departure := time.Now().UTC().Add(time.Hour)
	now := departure
	config.Now = func() time.Time { return now }
	observed := &observedChunkCameraRuntime{Runtime: runtime}
	game, err := slg.New(observed, config)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := authoritykv.NewEtcd([]string{cluster.store}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(cluster.config.World, cluster.config.Space))
	if err != nil {
		t.Fatal(err)
	}

	const blue, red = "blue", "red"
	start := foundation.Vec2{X: -16}
	troop, err := game.AddTroop(cluster.ctx, blue, "long march", start, 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := game.March(cluster.ctx, blue, slg.MarchRequest{
		ID: "camera-crossing", Troop: troop, Speed: 2, Waypoints: []foundation.Vec2{{X: 16}},
	}); err != nil {
		t.Fatal(err)
	}
	for i, x := range []float64{-24, -12, 0, 8, 10, 12, 14, 18, 22, 26} {
		if _, err := game.AddResource(cluster.ctx, fmt.Sprintf("resource-%d", i), foundation.Vec2{X: x}, 1); err != nil {
			t.Fatal(err)
		}
	}
	visibleResource, err := game.AddResource(cluster.ctx, "on point", foundation.Vec2{X: 28}, 1)
	if err != nil {
		t.Fatal(err)
	}

	dot := func(x float64) foundation.Bounds {
		pos := foundation.Vec2{X: x}
		return foundation.Bounds{Min: pos, Max: pos}
	}
	assertFrames := func(requests []slg.CameraRequest) []slg.Scene {
		t.Helper()
		var scenes []slg.Scene
		waitFor(t, cluster.ctx, "scoped and complete camera scenes agree", func(ctx context.Context) error {
			batch, err := game.CameraBatch(ctx, requests)
			if err != nil {
				return err
			}
			snapshot, err := game.CameraSnapshot(ctx)
			if err != nil {
				return err
			}
			for i, request := range requests {
				full, err := snapshot.Camera(ctx, request.Actor, request.Camera)
				if err != nil {
					return err
				}
				if !reflect.DeepEqual(batch[i], full) {
					return fmt.Errorf("scoped scene %d=%+v full=%+v", i, batch[i], full)
				}
			}
			scenes = batch
			return nil
		})
		return scenes
	}
	req := func(actor string, x float64) slg.CameraRequest {
		return slg.CameraRequest{Actor: actor, Camera: slg.Camera{Bounds: dot(x)}}
	}
	now = departure.Add(12 * time.Second)
	before := slgRecord(t, cluster.ctx, store, troop)
	if before.Authority.Node != "west" || before.State.Position != start {
		t.Fatalf("camera fixture committed the live position early: %+v", before.Authority)
	}
	// The troop is exactly on the east-screen point while the middle Cell
	// separates the camera from the stored authority at the west anchor.
	firstRequests := []slg.CameraRequest{
		req(blue, 8), req(red, 8), req(blue, 28),
		{Actor: blue, Camera: slg.Camera{Chunks: []foundation.GridCoord{{X: 1}}, Zoom: 2}},
	}
	scenes := assertFrames(firstRequests)
	if got := scenes[0].Entities; len(got) != 2 || got[0].ID != troop || got[0].Position.X != 8 {
		t.Fatalf("expected live troop and resource at exact boundary: %+v", scenes)
	}
	if len(scenes[1].Entities) != 1 || scenes[1].Entities[0].ID == troop ||
		len(scenes[2].Entities) != 1 || scenes[2].Entities[0].ID != visibleResource ||
		!reflect.DeepEqual(scenes[3].Chunks, []slg.ChunkSummary{{Coord: foundation.GridCoord{X: 1}, Resources: 4, Troops: 1}}) {
		t.Fatalf("fog, region union, or chunk membership mismatch: %+v", scenes)
	}
	largeSelection := slices.Clone(firstRequests)
	n := profile.MaxCandidateRegions + 1
	for i := range n {
		x := config.Bounds.Min.X + (config.Bounds.Max.X-config.Bounds.Min.X)*float64(i+1)/float64(n+1)
		point := foundation.Vec2{X: x, Y: config.Bounds.Min.Y}
		largeSelection = append(largeSelection, slg.CameraRequest{
			Actor: blue, Camera: slg.Camera{Bounds: foundation.Bounds{Min: point, Max: point}},
		})
	}
	assertFrames(largeSelection)
	if observed.successfulCoverageReads == 0 {
		t.Fatal("large selection did not complete a Chunk coverage query against the real Workers")
	}
	t.Logf("verified %d cameras with Chunk coverage against the same complete frame", len(largeSelection))

	regions := []foundation.Bounds{dot(8), dot(28)}
	selected, err := runtime.QueryCandidates(cluster.ctx, regions, slg.KindTroop)
	if err != nil {
		t.Fatal(err)
	}
	world, err := interest.Rectangle(config.Bounds)
	if err != nil {
		t.Fatal(err)
	}
	full, err := runtime.Query(cluster.ctx, world)
	if err != nil {
		t.Fatal(err)
	}
	scopedJSON, err := json.Marshal(selected)
	if err != nil {
		t.Fatal(err)
	}
	fullJSON, err := json.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if len(selected) != 3 || len(full) != 12 || len(scopedJSON) >= len(fullJSON) {
		t.Fatalf("unexpected candidate reduction: count %d/%d, JSON bytes %d/%d",
			len(selected), len(full), len(scopedJSON), len(fullJSON))
	}
	t.Logf("worker response rows %d scoped / %d full; JSON bytes %d scoped / %d full",
		len(selected), len(full), len(scopedJSON), len(fullJSON))

	if err := game.Redirect(cluster.ctx, blue, slg.MarchRequest{
		ID: "camera-redirect", Troop: troop, Speed: 2, Waypoints: []foundation.Vec2{{X: -24}},
	}); err != nil {
		t.Fatal(err)
	}
	redirected := slgRecord(t, cluster.ctx, store, troop)
	if redirected.Authority.Node != "east" || redirected.Authority.Epoch != before.Authority.Epoch+1 || redirected.State.Position.X != 8 {
		t.Fatalf("redirect did not migrate the committed anchor: %+v", redirected.Authority)
	}
	now = now.Add(10 * time.Second)
	scenes = assertFrames([]slg.CameraRequest{req(blue, -12), req(blue, 20)})
	if got := scenes[0].Entities; len(got) != 2 || got[0].ID != troop || got[0].Position.X != -12 || len(scenes[1].Entities) != 0 {
		t.Fatalf("new route missed the west point or leaked obsolete east route: %+v", scenes)
	}

	if err := game.Stop(cluster.ctx, blue, slg.StopRequest{ID: "camera-stop", Troop: troop}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(4 * time.Second)
	scenes = assertFrames([]slg.CameraRequest{req(blue, -12), req(blue, -20)})
	if got := scenes[0].Entities; len(got) != 2 || got[0].ID != troop || string(got[0].Components[slg.StatusKey]) != string(slg.Stopped) ||
		len(scenes[1].Entities) != 0 {
		t.Fatalf("canceled route still projected an advance: %+v", scenes)
	}
	stopped := slgRecord(t, cluster.ctx, store, troop)
	if stopped.Authority.Node != "west" || stopped.Authority.Epoch != redirected.Authority.Epoch+1 || len(stopped.Timers) != 0 {
		t.Fatalf("stop did not migrate or cancel owned timers: %+v", stopped.Authority)
	}
}

func TestNativeIndexedSLGReplicaResetAndDelta(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.ReplicaSpatialIndex = true
		config.IndexSize = config.ChunkSize
	})
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
	// Keep the actual movement timer in the future so the camera alone
	// advances along the trajectory while the durable anchor stays in the east.
	departure := time.Now().UTC().Add(time.Hour)
	now := departure
	config.Now = func() time.Time { return now }
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	const blue = "blue"
	anchor := foundation.Vec2{X: 12}
	troop, err := game.AddTroop(c.ctx, blue, "outside-anchor", anchor, 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := game.March(c.ctx, blue, slg.MarchRequest{
		ID: "indexed-camera-crossing", Troop: troop, Speed: 2, Waypoints: []foundation.Vec2{{X: -20}},
	}); err != nil {
		t.Fatal(err)
	}
	_, store := failoverStore(t, c.config, []string{c.store})
	original := slgRecord(t, c.ctx, store, troop)
	if original.Authority.Node != "east" || original.State.Position != anchor {
		t.Fatalf("fixture did not retain the remote trajectory anchor: %+v", original)
	}

	first := foundation.Vec2{X: 4, Y: -20}
	second := foundation.Vec2{X: 4, Y: -4}
	gap := foundation.Vec2{X: 4, Y: -12}
	addResource := func(name string, pos foundation.Vec2) foundation.EntityID {
		t.Helper()
		id, err := game.AddResource(c.ctx, name, pos, 1)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	removed := addResource("initial-selected-resource", first)
	retained := addResource("unchanged-selected-resource", second)
	const background = 16
	addResource("unselected-envelope-resource", gap)
	for i := range background - 1 {
		addResource(fmt.Sprintf("unselected-background-resource-%d", i), foundation.Vec2{X: 24, Y: 16})
	}
	selected := foundation.Vec2{X: -4}
	camera := slg.Camera{Bounds: cameraDot(selected.X, selected.Y)}
	checkScene := func(want []entity.View) {
		t.Helper()
		scenes, err := game.CameraBatch(c.ctx, []slg.CameraRequest{{Actor: blue, Camera: camera}, {Actor: "red", Camera: camera}})
		if err != nil || len(scenes) != 2 || len(scenes[1].Entities) != 0 || len(scenes[0].Entities) != len(want) {
			t.Fatalf("camera result: %+v, error: %v", scenes, err)
		}
		for i, expected := range want {
			view := scenes[0].Entities[i]
			if view.ID != expected.ID || view.Position != expected.Position ||
				view.Components[slg.RouteKey] != nil || view.Components[slg.OwnerKey] != nil {
				t.Fatalf("camera projection exposed internal state or returned the wrong trajectory: %+v", view)
			}
		}
	}
	now = departure.Add(7 * time.Second)
	checkScene(nil)
	now = departure.Add(8 * time.Second)
	checkScene([]entity.View{{ID: troop, Position: selected}})
	if current := slgRecord(t, c.ctx, store, troop); current.Revision != original.Revision || current.Authority != original.Authority {
		t.Fatalf("camera advanced the durable anchor: %+v", current)
	}

	topology, err := store.Topology(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	rectangles := mesh.ReplicaRequest{
		Bounds:     foundation.Bounds{Min: foundation.Vec2{X: selected.X, Y: first.Y}, Max: foundation.Vec2{X: first.X}},
		Regions:    []foundation.Bounds{camera.Bounds, cameraDot(first.X, first.Y), cameraDot(second.X, second.Y)},
		GlobalKind: slg.KindTroop, TopologyVersion: topology.Version,
	}
	coverage, err := interest.NewChunkCoverage(foundation.GridCoord{X: -1, Y: -3}, foundation.GridCoord{}, c.config.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	for _, coord := range []foundation.GridCoord{{X: -1}, {Y: -3}, {Y: -1}} {
		if err := coverage.Set(coord, coord); err != nil {
			t.Fatal(err)
		}
	}
	bitmap := mesh.ReplicaRequest{
		Bounds:        foundation.Bounds{Min: foundation.Vec2{X: -8, Y: -24}, Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkCoverage: coverage, GlobalKind: slg.KindTroop, TopologyVersion: topology.Version,
	}
	read := func(ctx context.Context, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		var frame mesh.ReplicaFrame
		err := mesh.Call(ctx, c.client, c.east, "/internal/v1/replica", c.config.Secret, request, &frame)
		return frame, err
	}
	checkChanges := func(frame mesh.ReplicaFrame, want map[foundation.EntityID]foundation.Vec2, tombstone foundation.EntityID) error {
		var previous foundation.EntityID
		rows := len(want)
		if tombstone != 0 {
			rows++
		}
		if len(frame.Changes) != rows {
			return fmt.Errorf("unexpected selected rows: %+v", frame)
		}
		for _, change := range frame.Changes {
			if change.ID <= previous {
				return fmt.Errorf("unordered or duplicate changes: %+v", frame)
			}
			previous = change.ID
			if change.ID == tombstone && change.Replica == nil {
				continue
			}
			position, found := want[change.ID]
			replica := change.Replica
			if !found || replica == nil || replica.Owner != "east" || replica.View.ID != change.ID ||
				replica.View.Position != position || change.ID == troop && (replica.Epoch != original.Authority.Epoch || replica.View.Kind != slg.KindTroop) {
				return fmt.Errorf("unexpected change: %+v", change)
			}
		}
		return nil
	}
	requests := []mesh.ReplicaRequest{rectangles, bitmap}
	for i, request := range requests {
		if request.Bounds.Contains(anchor) || !request.Bounds.Contains(gap) || request.Matches(gap, slg.KindResource) ||
			!request.Matches(first, slg.KindResource) || !request.Matches(second, slg.KindResource) {
			t.Fatalf("selection %d does not distinguish the anchor and the envelope hole", i)
		}
		boxes := request.Regions
		if len(boxes) == 0 {
			boxes = []foundation.Bounds{request.Bounds}
		}
		var probes int64
		for _, box := range boxes {
			lo, loErr := foundation.LocateGrid(box.Min, c.config.IndexSize)
			hi, hiErr := foundation.LocateGrid(box.Max, c.config.IndexSize)
			if loErr != nil || hiErr != nil {
				t.Fatalf("selection %d cannot use the replica grid: %v, %v", i, loErr, hiErr)
			}
			probes += (hi.X - lo.X + 1) * (hi.Y - lo.Y + 1)
		}
		const supplierRows = background + 3
		// The mask's outer bucket at X=8 also covers the troop anchor.
		// The background resources at X=24 remain beyond all selected buckets.
		const maxCandidateRows = 4
		if probes+maxCandidateRows > supplierRows {
			t.Fatalf("selection %d would fall back to a scan: %d probes and up to %d candidates for %d rows",
				i, probes, maxCandidateRows, supplierRows)
		}
		waitFor(t, c.ctx, fmt.Sprintf("east Reset for selection %d", i), func(ctx context.Context) error {
			frame, err := read(ctx, request)
			if err != nil || !frame.Reset || frame.Base != 0 || frame.Sequence == 0 || frame.Generation != original.Authority.Incarnation {
				return fmt.Errorf("invalid reset metadata %+v: %v", frame, err)
			}
			if err := checkChanges(frame, map[foundation.EntityID]foundation.Vec2{troop: anchor, removed: first, retained: second}, 0); err != nil {
				return err
			}
			requests[i].Generation, requests[i].After = frame.Generation, frame.Sequence
			return nil
		})
	}
	command := mesh.CommandRequest{ID: "indexed-camera-leave-selection", Command: entity.Command{
		Target: removed, Kind: entity.Move, Vector: gap,
	}}
	if moved := c.awaitCommand(c.east, command); moved.Node != "east" {
		t.Fatalf("static update moved authority: %+v", moved)
	}
	added := addResource("new-selected-resource", first)
	for i, request := range requests {
		waitFor(t, c.ctx, fmt.Sprintf("east delta for selection %d", i), func(ctx context.Context) error {
			frame, err := read(ctx, request)
			if err != nil || frame.Reset || frame.Base != request.After || frame.Sequence <= request.After || frame.Generation != request.Generation {
				return fmt.Errorf("invalid delta metadata %+v: %v", frame, err)
			}
			return checkChanges(frame, map[foundation.EntityID]foundation.Vec2{added: first}, removed)
		})
		request.Generation, request.After = "", 0
		frame, err := read(c.ctx, request)
		if err != nil || !frame.Reset || frame.Base != 0 || frame.Generation != original.Authority.Incarnation {
			t.Fatalf("invalid rebuilt reset for selection %d: %+v, %v", i, frame, err)
		}
		if err := checkChanges(frame, map[foundation.EntityID]foundation.Vec2{troop: anchor, added: first, retained: second}, 0); err != nil {
			t.Fatalf("rebuilt reset for selection %d: %v", i, err)
		}
	}
}
