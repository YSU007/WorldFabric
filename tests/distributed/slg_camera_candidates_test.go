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
