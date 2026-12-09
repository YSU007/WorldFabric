package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStickySLGMarchAndRetainedCamera(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
		config.EventTimerWorkCache = true
		config.EventSettledWorkCache = true
		config.EventDeadlineWorkIndex = true
		config.EventAnchoredPlans = true
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	runtime, err := profilemesh.New(c.config, []string{c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize, config.CameraChunkCoverage = c.config.Bounds, c.config.ChunkSize, true
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	const owner = "north"
	troop, err := game.AddTroop(c.ctx, owner, "Scouts", foundation.Vec2{X: -4}, 25)
	if err != nil {
		t.Fatal(err)
	}
	setup := slgRecord(t, c.ctx, store, troop)
	if setup.Authority.Node != "west" || setup.Authority.Cell != "west" {
		t.Fatalf("unexpected initial authority: %+v", setup.Authority)
	}
	destination := foundation.Vec2{X: 12, Y: 1}
	resource, err := game.AddResource(c.ctx, "landmark", destination, 1)
	if err != nil {
		t.Fatal(err)
	}
	request := slg.MarchRequest{
		ID: "sticky-crossing-plan", Troop: troop, Speed: 8, Waypoints: []foundation.Vec2{destination},
	}
	if err := game.March(c.ctx, owner, request); err != nil {
		t.Fatal(err)
	}
	planned := slgRecord(t, c.ctx, store, troop)
	if planned.Authority != setup.Authority || len(planned.Timers) != 1 {
		t.Fatalf("crossing plan lacked one durable timer: %+v", planned)
	}
	key, err := planned.Timers[0].FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "V5 arrival settles across geometry without changing the authority", func(ctx context.Context) error {
		record, placement, err := store.GetActivePlacement(ctx, troop)
		if err != nil {
			return err
		}
		if record.Authority != setup.Authority || record.Fencing != setup.Fencing || record.Migration != nil {
			t.Fatalf("march moved authority: %+v", record)
		}
		if record.State.Position != destination || placement.Cell != "east" || len(record.Timers) != 0 {
			return fmt.Errorf("arrival pending at %+v with %d timers", record.State.Position, len(record.Timers))
		}
		found, err := store.LookupReceipt(ctx, troop, key)
		if err != nil {
			return err
		}
		if !found || record.State.Version != planned.State.Version+1 || record.State.ViewVersion != planned.State.ViewVersion+1 {
			t.Fatalf("arrival did not atomically apply once with a receipt: %+v", record)
		}
		return nil
	})

	observer := &profile.Observer{ID: strings.Repeat("d", 32)}
	chunk, err := foundation.LocateGrid(destination, c.config.ChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	cameras := []slg.CameraRequest{
		{Actor: owner, Camera: slg.Camera{Bounds: cameraDot(destination.X, destination.Y)}},
		{Actor: "rival", Camera: slg.Camera{Bounds: cameraDot(destination.X, destination.Y)}},
		{Actor: owner, Camera: slg.Camera{Chunks: []foundation.GridCoord{chunk}, Zoom: 2}},
	}
	waitFor(t, c.ctx, "east cameras see only authorized sticky state and the correct chunk totals", func(ctx context.Context) error {
		observer.Serial++
		frame, err := game.CaptureCamerasObserved(ctx, observer, cameras)
		if err != nil {
			return err
		}
		scenes := make([]slg.Scene, len(cameras))
		for i := range cameras {
			scenes[i], err = frame.Scene(ctx, i)
			if err != nil {
				return err
			}
		}
		if len(scenes[0].Entities) != 2 || len(scenes[1].Entities) != 1 || scenes[1].Entities[0].ID != resource ||
			!reflect.DeepEqual(scenes[2].Chunks, []slg.ChunkSummary{{Coord: chunk, Resources: 1, Troops: 1}}) {
			return fmt.Errorf("unexpected sticky camera scenes: %+v", scenes)
		}
		for _, view := range scenes[0].Entities {
			if view.ID == troop && view.Position == destination {
				if view.Components[slg.RouteKey] != nil || view.Components[slg.OwnerKey] != nil {
					t.Fatalf("camera exposed internal troop components: %+v", view)
				}
				return nil
			}
		}
		return fmt.Errorf("remote sticky troop unavailable at destination: %+v", scenes[0])
	})

	request.ID, request.Waypoints, request.Speed = "sticky-routed-plan", []foundation.Vec2{{X: 20, Y: 1}}, 1
	if err := game.March(c.ctx, owner, request); err != nil {
		t.Fatal(err)
	}
	final, err := store.GetActive(c.ctx, troop)
	if err != nil || final.Authority != setup.Authority || len(final.Timers) != 1 {
		t.Fatalf("second plan did not route from geometric east to canonical west: %+v, %v", final, err)
	}
	if state, err := game.Troop(c.ctx, owner, troop); err != nil || state.Status != slg.Marching {
		t.Fatalf("second plan could not read remote current authority: %+v, %v", state, err)
	}
}

func TestCommittedPlanMoverTilesFollowDurableSLG(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SpatialTileDepth = 4
		config.DurableStickyOwnership = true
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.EventWorkMarkerDelta, config.EventTimerWorkCache = true, true
		config.EventSettledWorkCache, config.EventDeadlineWorkIndex, config.EventAnchoredPlans = true, true, true
	})
	ports := authorityAddresses(t, 2)
	c.westProcess.stop()
	c.eastProcess.stop()
	c.westProcess = c.startWorkerAtStore("planned-tiles-west", "west", c.store, "-management-listen", ports[0], "-management-committed-tiles")
	c.eastProcess = c.startWorkerAtStore("planned-tiles-east", "east", c.store, "-management-listen", ports[1], "-management-committed-tiles")
	west, east := committedTileClient(t, c, ports[0]), committedTileClient(t, c, ports[1])
	aggregate, err := studio.NewCluster([]v1.Backend{west, east})
	if err != nil {
		t.Fatal(err)
	}
	caps, err := aggregate.Capabilities(c.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.CommittedSpatialTilePlanMoversQuery) {
		t.Fatalf("committed plan movement discovery: %+v %v", caps, err)
	}
	_, store := failoverStore(t, c.config, []string{c.store})
	runtime, err := profilemesh.New(c.config, []string{c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	const owner = "north"
	troop, err := game.AddTroop(c.ctx, owner, "Planned scouts", foundation.Vec2{X: -8}, 20)
	if err != nil {
		t.Fatal(err)
	}
	first := slgRecord(t, c.ctx, store, troop)
	q := v1.TileQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Committed: true,
		Population: v1.TileCommittedPositionMovers, Level: 2, Width: 4, Height: 4}
	executable := filepath.Join(c.work, "wfctl-committed-position")
	build := exec.CommandContext(c.ctx, "go", "build", "-o", executable, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	awaitEmptyAuthorityTiles(t, c, aggregate, q, first.Revision)

	samples, stopped := make(chan v1.SpatialTilePage, 16), make(chan error, 1)
	streamCtx, endStream := context.WithTimeout(c.ctx, 22*time.Second)
	defer endStream()
	source, err := west.Capabilities(streamCtx)
	if err != nil {
		t.Fatal(err)
	}
	streamClient, err := v1.NewClient("http://"+ports[0], &http.Client{Transport: c.client.Transport})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		stopped <- streamClient.WithInstance(source.InstanceID).WatchSpatialTiles(streamCtx, q, func(_ v1.SpatialTileFrame, page v1.SpatialTilePage) error {
			select {
			case samples <- page:
				return nil
			case <-streamCtx.Done():
				return streamCtx.Err()
			}
		})
	}()
	waitSample := func(check func(v1.SpatialTilePage) bool) v1.SpatialTilePage {
		t.Helper()
		for {
			select {
			case err := <-stopped:
				t.Fatalf("actual Management stream ended before required sample: %v", err)
			case <-streamCtx.Done():
				t.Fatalf("actual Management stream missing committed plan state: %v", streamCtx.Err())
			case page := <-samples:
				if page.Matches(q, "") && check(page) {
					return page
				}
			}
		}
	}
	waitSample(func(page v1.SpatialTilePage) bool { return page.LogicalCount == 0 })
	if err := game.March(c.ctx, owner, slg.MarchRequest{ID: "committed-planned-mover", Troop: troop, Speed: 2,
		Waypoints: []foundation.Vec2{{X: 2}, {X: 8}}}); err != nil {
		t.Fatal(err)
	}
	planned := slgRecord(t, c.ctx, store, troop)
	if len(planned.Timers) != 2 {
		t.Fatalf("real SLG plan has %d positional timers", len(planned.Timers))
	}
	left := waitSample(func(page v1.SpatialTilePage) bool { return tileContainsOnly(page, -8) })
	command := exec.CommandContext(c.ctx, executable, "worlds", "overview", "-runtime", "http://"+ports[0],
		"-population", v1.TileCommittedPositionMovers)
	output, err := command.CombinedOutput()
	var cli v1.SpatialTilePage
	if err != nil || json.Unmarshal(output, &cli) != nil || cli.Population != q.Population || cli.Revision < left.Revision ||
		cli.LogicalCount != 1 || cli.StorageCluster != left.StorageCluster {
		t.Fatalf("wfctl differs from actual plan feed: %v %s", err, output)
	}
	overview, err := streamClient.WithInstance(source.InstanceID).WorldOverview(c.ctx, q.World)
	if err != nil || len(overview.Spaces) != 1 || overview.Spaces[0].Revision < left.Revision ||
		overview.Spaces[0].PlannedMovers == nil || *overview.Spaces[0].PlannedMovers != 1 ||
		overview.Spaces[0].LogicalCount != 1 || overview.Spaces[0].CommittedMovers != nil {
		t.Fatalf("same-revision World overview planned population differs from the actual queued troop: %+v %v", overview, err)
	}
	t.Logf("whole Space overview revision %d counts one planned mover", overview.Spaces[0].Revision)
	right := waitSample(func(page v1.SpatialTilePage) bool { return tileContainsOnly(page, 2) })
	done := waitSample(func(page v1.SpatialTilePage) bool { return page.LogicalCount == 0 })
	endStream()
	current, placement, err := store.GetActivePlacement(c.ctx, troop)
	if err != nil || done.Revision <= right.Revision || right.Revision <= left.Revision || left.Revision < uint64(planned.Revision) ||
		current.Authority != first.Authority || len(current.Timers) != 0 || current.State.Position.X != 8 || placement.Cell != "east" {
		t.Fatalf("committed route and filtered samples disagree: %+v %+v %+v %+v %v", left, right, done, current, err)
	}
	awaitEmptyAuthorityTiles(t, c, aggregate, q, current.Revision)
	all := q
	all.Population = ""
	awaitCommittedTiles(t, c, aggregate, all, current.Revision, 8)
	t.Logf("real scheduled-position population 0→1 West→1 East→0, sampled revisions %d, %d, %d; actual authority %s",
		left.Revision, right.Revision, done.Revision, current.Authority.Node)
	if os.Getenv("WF_STUDIO_COMMITTED_PLAN_TILES_BROWSER") == "1" {
		root, err := filepath.Abs("../..")
		if err != nil {
			t.Fatal(err)
		}
		origin := startCommittedTilesStudio(t, c, ports, root)
		trigger := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/march" {
				http.NotFound(w, r)
				return
			}
			if err := game.March(r.Context(), owner, slg.MarchRequest{ID: "browser-committed-planned-mover",
				Troop: troop, Speed: 2, Waypoints: []foundation.Vec2{{X: -6}}}); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		defer trigger.Close()
		args := []string{"--prefix", "web/studio", "run", "e2e", "--", "--workers", "1", "--grep", "renders committed planned movement"}
		if output := os.Getenv("WF_STUDIO_COMMITTED_TILES_ARTIFACTS"); output != "" {
			args = append(args, "--output", output)
		}
		browser := exec.CommandContext(c.ctx, "npm", args...)
		browser.Dir = root
		browser.Env = append(os.Environ(), "WF_STUDIO_COMMITTED_TILES_ORIGIN="+origin, "WF_STUDIO_COMMITTED_PLAN_MARCH="+trigger.URL+"/march")
		if output, err := browser.CombinedOutput(); err != nil {
			t.Fatalf("actual committed plan navigation Chromium: %v %s", err, output)
		} else {
			t.Logf("actual committed plan navigation Chromium: %s", output)
		}
	}
}
