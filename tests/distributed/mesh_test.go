package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestMeshProcessesRecoverAfterWorkerRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three processes on local TCP ports")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "deployments", "mesh", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	configPath := filepath.Join(work, "mesh.json")
	if err := os.WriteFile(configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := mesh.LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	config.SpatialTileDepth = 4
	data, err = json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	coordinator, world := buildServices(t, ctx, root, work)
	addresses := reserveAddresses(t)
	directory := "http://" + addresses[0]
	west := "http://" + addresses[1]
	east := "http://" + addresses[2]
	client := mesh.NewHTTPClient()

	managementAddresses := authorityAddresses(t, 3)
	managementAddress := managementAddresses[0]
	nodeManagement := map[foundation.NodeID]string{"west": managementAddresses[1], "east": managementAddresses[2]}
	directoryProcess := startService(t, work, "coordinator", coordinator, "-config", configPath, "-listen", addresses[0],
		"-management-listen", managementAddress, "-management-id", "test-coordinator")
	waitHealthy(t, ctx, "coordinator", client, directory, directoryProcess)
	startWorker := func(name string, node foundation.NodeID, address, endpoint string) *serviceProcess {
		t.Helper()
		process := startService(t, work, name, world, "-mesh", configPath, "-node", string(node),
			"-listen", address, "-advertise", endpoint, "-directory", directory, "-management-listen", nodeManagement[node])
		waitHealthy(t, ctx, name, client, endpoint, process)
		return process
	}
	westProcess := startWorker("west", "west", addresses[1], west)
	eastProcess := startWorker("east", "east", addresses[2], east)

	eastAPI, err := v1.NewClient("http://"+nodeManagement["east"], client)
	if err != nil {
		t.Fatal(err)
	}
	eastCaps, err := eastAPI.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(eastCaps.Queries, "native-event-watch") || slices.Contains(eastCaps.EventTypes, runtimeevents.WorldCreated) ||
		slices.Contains(eastCaps.EventTypes, runtimeevents.HandoffStage) || slices.Contains(eastCaps.EventTypes, runtimeevents.TimerScheduled) {
		t.Fatalf("ephemeral capabilities misrepresent fixed ownership or persistence: %+v", eastCaps)
	}
	readEvents := func(typ string, id foundation.EntityID, after v1.EventCursor) (v1.EventPage, error) {
		return eastAPI.Events(ctx, v1.EventQuery{World: config.World, Space: config.Space, Worker: "east", Type: typ, Entity: id, After: after})
	}
	initialEvents, err := readEvents(runtimeevents.WorkerStarted, 0, v1.EventCursor{})
	if err != nil || len(initialEvents.Events) != 1 || initialEvents.Events[0].SourceGeneration != eastCaps.InstanceID {
		t.Fatalf("expected the actual start of the ephemeral Worker: %+v %v", initialEvents, err)
	}

	call := func(callCtx context.Context, endpoint, path string, input, output any) error {
		return mesh.Call(callCtx, client, endpoint, path, config.ClientToken, input, output)
	}
	query := func(callCtx context.Context, endpoint string) ([]entity.View, error) {
		var views []entity.View
		err := call(callCtx, endpoint, "/v1/query", config.Bounds, &views)
		return views, err
	}
	waitFor(t, ctx, "both workers ready for cross-node query", func(probeCtx context.Context) error {
		_, err := query(probeCtx, west)
		return err
	})
	if err := mesh.Call(ctx, client, west, "/v1/query", config.Secret, config.Bounds, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("internal credential accepted as client bearer: %v", err)
	}
	spawn := func(endpoint, kind string, position foundation.Vec2, node foundation.NodeID) mesh.Authority {
		t.Helper()
		var authority mesh.Authority
		spec := entity.Spec{Kind: kind, Position: position, Components: map[string]entity.Component{
			"public": {Public: true, Data: []byte("initial")},
			"secret": {Data: []byte("private actor state")},
		}}
		if err := call(ctx, endpoint, "/v1/spawn", spec, &authority); err != nil {
			t.Fatalf("spawn %s through %s: %v", kind, endpoint, err)
		}
		if authority.Entity == 0 || authority.Epoch == 0 || authority.Node != node || authority.Incarnation == "" {
			t.Fatalf("spawn authority = %+v, want node %s with a versioned authority", authority, node)
		}
		return authority
	}
	westEntity := spawn(west, "west-real", foundation.Vec2{X: -8}, "west")
	eastEntity := spawn(east, "east-real", foundation.Vec2{X: 8}, "east")
	if westEntity.Entity == eastEntity.Entity {
		t.Fatal("nodes reused an entity ID")
	}
	westAPI, err := v1.NewClient("http://"+nodeManagement["west"], client)
	if err != nil {
		t.Fatal(err)
	}
	tileCluster, err := studio.NewCluster([]v1.Backend{westAPI, eastAPI})
	if err != nil {
		t.Fatal(err)
	}
	tileServer := httptest.NewServer(studio.New(ctx, tileCluster, nil, 200*time.Millisecond).Handler(http.NotFoundHandler()))
	t.Cleanup(tileServer.Close)
	tileCaps, err := tileCluster.Capabilities(ctx)
	if err != nil || !slices.Contains(tileCaps.Queries, v1.SpatialTilesQuery) || !slices.Contains(tileCaps.Queries, v1.WorldOverviewQuery) {
		t.Fatalf("fixed Mesh tile capability: %+v %v", tileCaps.Queries, err)
	}
	tileQuery := v1.TileQuery{World: config.World, Space: config.Space, Level: 2, Width: 4, Height: 4}
	readTiles := func(c context.Context, instance string) (v1.SpatialTilePage, error) {
		params := url.Values{"instance": {instance}, "world": {string(config.World)}, "space": {string(config.Space)},
			"level": {"2"}, "width": {"4"}, "height": {"4"}}
		req, err := http.NewRequestWithContext(c, http.MethodGet, tileServer.URL+"/studio/v1/spatial/tiles?"+params.Encode(), nil)
		if err != nil {
			return v1.SpatialTilePage{}, err
		}
		resp, err := tileServer.Client().Do(req)
		if err != nil {
			return v1.SpatialTilePage{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return v1.SpatialTilePage{}, fmt.Errorf("tile query: %s", resp.Status)
		}
		var page v1.SpatialTilePage
		if err := json.NewDecoder(io.LimitReader(resp.Body, 256*1024)).Decode(&page); err != nil {
			return v1.SpatialTilePage{}, err
		}
		if !page.Matches(tileQuery, instance) {
			return v1.SpatialTilePage{}, fmt.Errorf("invalid fixed Mesh tile page: %+v", page)
		}
		return page, nil
	}
	directoryManagement, err := v1.NewClient("http://"+managementAddress, client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := directoryManagement.Capabilities(ctx)
	if err != nil || caps.NodeID != "test-coordinator" || caps.NodeRole != "coordinator" ||
		!slices.Contains(caps.Queries, "cluster-topology") || caps.WorldID != config.World {
		t.Fatalf("unexpected real Coordinator capabilities: %+v %v", caps, err)
	}
	layout, err := directoryManagement.Topology(ctx, config.World, config.Space)
	if err != nil || len(layout.Nodes) != 1 || layout.Nodes[0].Ready == nil || !*layout.Nodes[0].Ready ||
		layout.Nodes[0].InstanceID != caps.InstanceID || len(layout.Cells) != 0 ||
		!slices.Equal(layout.Links, []v1.TopologyLink{
			{From: "east", To: "test-coordinator", Kind: "directory.registration"},
			{From: "west", To: "test-coordinator", Kind: "directory.registration"},
		}) {
		t.Fatalf("unexpected real Coordinator registration topology: %+v %v", layout, err)
	}
	if _, err := directoryManagement.Topology(ctx, "wrong-world", config.Space); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("Coordinator topology crossed scope: %v", err)
	}
	results, err := directoryManagement.Diagnostics(ctx, config.World, config.Space)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"coordinator.directory.registered_nodes", "coordinator.directory.grants"} {
		if !slices.ContainsFunc(results, func(metric v1.Metric) bool {
			return metric.Name == name && metric.Scope == "test-coordinator" && metric.Value == "2"
		}) {
			t.Fatalf("Coordinator metric %s disagrees with real directory registrations and grants: %+v", name, results)
		}
	}

	checkWorld := func(callCtx context.Context, endpoint string, expected map[foundation.EntityID]foundation.Vec2) error {
		views, err := query(callCtx, endpoint)
		if err != nil {
			return err
		}
		if len(views) != len(expected) {
			return fmt.Errorf("views = %+v, expected IDs and positions %v", views, expected)
		}
		seen := make(map[foundation.EntityID]struct{}, len(views))
		for _, view := range views {
			position, ok := expected[view.ID]
			_, duplicate := seen[view.ID]
			if !ok || duplicate || view.Position != position {
				return fmt.Errorf("unexpected, duplicate, or stale view: %+v", view)
			}
			if _, ok := view.Components["secret"]; ok {
				return fmt.Errorf("private component leaked for entity %d", view.ID)
			}
			seen[view.ID] = struct{}{}
		}
		return nil
	}
	initial := map[foundation.EntityID]foundation.Vec2{
		westEntity.Entity: {X: -8},
		eastEntity.Entity: {X: 8},
	}
	for _, endpoint := range []string{west, east} {
		waitFor(t, ctx, "local and remote views from "+endpoint, func(probeCtx context.Context) error {
			return checkWorld(probeCtx, endpoint, initial)
		})
	}
	assertTileCounts := func(page v1.SpatialTilePage, expected map[foundation.EntityID]foundation.Vec2) {
		t.Helper()
		if page.LogicalCount != uint64(len(expected)) {
			t.Fatalf("whole Space total = %d, want %d", page.LogicalCount, len(expected))
		}
		for _, tile := range page.Tiles {
			var count uint64
			for _, position := range expected {
				if position.X >= tile.Bounds.Min.X && position.X < tile.Bounds.Max.X &&
					position.Y >= tile.Bounds.Min.Y && position.Y < tile.Bounds.Max.Y {
					count++
				}
			}
			if tile.LogicalCount != count {
				t.Fatalf("tile %d/%d = %d, want %d (bounds %+v)", tile.X, tile.Y, tile.LogicalCount, count, tile.Bounds)
			}
		}
	}
	complete, err := readTiles(ctx, tileCaps.InstanceID)
	if err != nil || complete.Coverage != v1.TileCoverageComplete || len(complete.Sources) != 2 {
		t.Fatalf("complete fixed-owner aggregate: %+v %v", complete, err)
	}
	assertTileCounts(complete, initial)
	overview, overviewStatus, err := readStudioWorldOverview(ctx, tileServer, config.World, tileCaps.InstanceID)
	if err != nil || overviewStatus != http.StatusOK || overview.KnownCount != 2 || overview.Coverage != v1.TileCoverageComplete ||
		len(overview.Spaces) != 1 || overview.Spaces[0].Bounds != complete.WorldBounds ||
		overview.Spaces[0].OpenObservers != nil || overview.Spaces[0].PendingCommands != nil {
		t.Fatalf("fixed Mesh world overview: %+v status=%d %v", overview, overviewStatus, err)
	}
	if _, status, err := readStudioWorldOverview(ctx, tileServer, "other-world", tileCaps.InstanceID); err != nil || status != http.StatusForbidden {
		t.Fatalf("incorrect World scope was accepted: status=%d %v", status, err)
	}
	if _, status, err := readStudioWorldOverview(ctx, tileServer, config.World, "other-instance"); err != nil || status != http.StatusNotFound {
		t.Fatalf("incorrect instance scope was accepted: status=%d %v", status, err)
	}

	projected, err := eastAPI.WithInstance(eastCaps.InstanceID).SpatialTiles(ctx, tileQuery)
	if err != nil || projected.LogicalCount != 0 || projected.ProjectedCount != 1 ||
		projected.Consistency != v1.TileConsistencyPublication || projected.Sources[0].WorkerID != "east" {
		t.Fatalf("direct Worker sample mixed the neighbor and local counts: %+v %v", projected, err)
	}
	move := func(target foundation.EntityID, x float64) entity.Command {
		return entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: x}}
	}
	if err := call(ctx, west, "/v1/apply", move(eastEntity.Entity, 11), nil); err != nil {
		t.Fatalf("route west -> east command: %v", err)
	}
	initial[eastEntity.Entity] = foundation.Vec2{X: 11}
	moved, err := eastAPI.Entity(ctx, config.World, config.Space, eastEntity.Entity)
	if err != nil || moved.Position.X != 11 || moved.AuthorityWorker != "east" || moved.Epoch != eastEntity.Epoch {
		t.Fatalf("unexpected actual state after routed write: %+v %v", moved, err)
	}
	assertEntityEvent := func(kind string, id foundation.EntityID, version foundation.Version, after v1.EventCursor) {
		t.Helper()
		result, err := readEvents(kind, id, after)
		if err != nil || len(result.Events) != 1 {
			t.Fatalf("wanted one %s event for %d: %+v %v", kind, id, result, err)
		}
		event := result.Events[0]
		payload, ok := event.Payload.(map[string]any)
		if event.EventOrigin != v1.NativeRuntimeEvent || event.SourceGeneration != eastEntity.Incarnation ||
			event.EntityID != id || event.WorkerID != "east" || event.CellID != "east" || event.Epoch != eastEntity.Epoch ||
			event.StateVersion != version || event.TopologyVersion != 1 || event.LogicalTick == nil || event.SimTimeNS == nil ||
			event.MigrationID != "" || event.CommandID != "" || !ok || payload["authority"] != "east" || payload["revision"] != nil {
			t.Fatalf("event differs from the actual in-memory authority: %+v", event)
		}
	}
	assertEntityEvent(runtimeevents.EntityCreated, eastEntity.Entity, 1, initialEvents.Next)
	assertEntityEvent(runtimeevents.EntityChanged, eastEntity.Entity, moved.Version, initialEvents.Next)
	stale := eastEntity
	stale.Incarnation = "an-older-worker"
	callErr := mesh.Call(ctx, client, east, "/internal/v1/apply", config.Secret,
		mesh.RoutedCommand{Authority: stale, Command: move(eastEntity.Entity, 12)}, nil)
	if !httpStatus(callErr, http.StatusConflict) {
		t.Fatalf("real ephemeral Worker accepted the stale process identity: %v", callErr)
	}
	rejected, err := readEvents(runtimeevents.AuthorityRejected, eastEntity.Entity, initialEvents.Next)
	if err != nil || len(rejected.Events) != 1 || rejected.Events[0].EventOrigin != v1.NativeRuntimeEvent ||
		rejected.Events[0].WorkerID != "east" || rejected.Events[0].CommandID != "" {
		t.Fatalf("missing native decision for the stale route: %+v %v", rejected, err)
	}
	if unchanged, err := eastAPI.Entity(ctx, config.World, config.Space, eastEntity.Entity); err != nil ||
		unchanged.Position != moved.Position || unchanged.Version != moved.Version {
		t.Fatalf("unacknowledged command mutated state: %+v %v", unchanged, err)
	}
	temp := spawn(east, "temporary-ephemeral-lifecycle", foundation.Vec2{X: 9}, "east")
	if err := call(ctx, west, "/v1/apply", entity.Command{Target: temp.Entity, Kind: entity.Despawn}, nil); err != nil {
		t.Fatalf("route a deletion to the ephemeral owner: %v", err)
	}
	assertEntityEvent(runtimeevents.EntityDeleted, temp.Entity, 1, initialEvents.Next)
	if _, err := eastAPI.Entity(ctx, config.World, config.Space, temp.Entity); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("removed entity stayed inspectable: %v", err)
	}

	previousEvents, err := readEvents("", 0, initialEvents.Next)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "remote position revision across cache refresh", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, initial)
	})

	if os.Getenv("WF_STUDIO_EPHEMERAL_MESH") == "1" {
		studioAddress := authorityAddresses(t, 1)[0]
		studioOrigin := "http://" + studioAddress
		startService(t, work, "ephemeral-studio", filepath.Join(root, "web/studio/.build/studiod"), "-listen", studioAddress,
			"-runtime", "http://"+nodeManagement["west"], "-runtime", "http://"+nodeManagement["east"],
			"-assets", filepath.Join(root, "web/studio/dist"))
		waitForStudioCapabilities(t, ctx, client, studioOrigin)
		failure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/east-outage" {
				http.NotFound(w, r)
				return
			}
			eastProcess.stop()
			w.WriteHeader(http.StatusNoContent)
		}))
		defer failure.Close()
		browser := exec.CommandContext(ctx, "npm", "--prefix", "web/studio", "run", "e2e")
		browser.Dir = root
		browser.Env = append(os.Environ(), "WF_STUDIO_EPHEMERAL_ORIGIN="+studioOrigin, "WF_STUDIO_EPHEMERAL_OUTAGE="+failure.URL+"/east-outage",
			"WF_STUDIO_EPHEMERAL_ENTITY="+strconv.FormatUint(uint64(eastEntity.Entity), 10),
			"WF_STUDIO_EPHEMERAL_VERSION="+strconv.FormatUint(uint64(moved.Version), 10))
		if output, err := browser.CombinedOutput(); err != nil {
			t.Fatalf("real ephemeral Chromium: %v %s", err, output)
		} else {
			t.Logf("real ephemeral Chromium: %s", output)
		}
	}

	eastProcess.stop()
	waitFor(t, ctx, "west rejects an incomplete world after east is killed", func(probeCtx context.Context) error {
		views, err := query(probeCtx, west)
		var response *mesh.HTTPError
		if errors.As(err, &response) && response.Status >= 500 {
			return nil
		}
		return fmt.Errorf("incomplete query returned views %v, error %v", views, err)
	})
	waitFor(t, ctx, "full roster expires while East is stopped", func(probeCtx context.Context) error {
		if _, err := tileCluster.Capabilities(probeCtx); err == nil {
			return fmt.Errorf("roster still answers with both Workers")
		}
		return nil
	})
	partial, err := readTiles(ctx, tileCaps.InstanceID)
	if err != nil || partial.Coverage != v1.TileCoveragePartial || !slices.Equal(partial.MissingWorkers, []foundation.NodeID{"east"}) ||
		len(partial.Sources) != 1 || partial.Sources[0].WorkerID != "west" {
		t.Fatalf("unavailable Worker must have explicit missing coverage: %+v %v", partial, err)
	}
	assertTileCounts(partial, map[foundation.EntityID]foundation.Vec2{westEntity.Entity: {X: -8}})
	overview, overviewStatus, err = readStudioWorldOverview(ctx, tileServer, config.World, tileCaps.InstanceID)
	if err != nil || overviewStatus != http.StatusOK || overview.Coverage != v1.TileCoveragePartial ||
		!slices.Equal(overview.MissingSpaces, []foundation.SpaceID{config.Space}) || len(overview.Spaces) != 0 {
		t.Fatalf("fixed Mesh overview treated a partially observed Space as exact: %+v status=%d %v", overview, overviewStatus, err)
	}
	t.Logf("whole Space counted %d logical entities; during real East outage counted %d with missing %v", complete.LogicalCount, partial.LogicalCount, partial.MissingWorkers)
	eastReplacementProcess := startWorker("east-replacement", "east", addresses[2], east)
	replacementEvents, err := readEvents("", 0, previousEvents.Next)
	if err != nil || !slices.Contains(replacementEvents.Gap, "generation_changed") || replacementEvents.Next.Generation == eastCaps.InstanceID ||
		slices.ContainsFunc(replacementEvents.Events, func(event v1.Event) bool { return event.EntityID == eastEntity.Entity }) {
		t.Fatalf("resuming a replaced ephemeral Worker did not reset its native stream: %+v %v", replacementEvents, err)
	}
	t.Logf("ephemeral Worker %s emitted its own committed entity lifecycle and rejected the old route, then reset to %s",
		previousEvents.Next.Generation, replacementEvents.Next.Generation)
	waitFor(t, ctx, "query resync after east replacement", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, map[foundation.EntityID]foundation.Vec2{westEntity.Entity: {X: -8}})
	})
	if err := call(ctx, west, "/v1/apply", move(eastEntity.Entity, 12), nil); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("old ID remained routable after restart: %v", err)
	}

	replacement := spawn(east, "east-replacement", foundation.Vec2{X: 10}, "east")
	if replacement.Entity == eastEntity.Entity || replacement.Entity == westEntity.Entity ||
		replacement.Incarnation == eastEntity.Incarnation {
		t.Fatalf("restart reused entity or node incarnation: old=%+v new=%+v", eastEntity, replacement)
	}
	waitFor(t, ctx, "world includes freshly registered replica instead of old entity", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, map[foundation.EntityID]foundation.Vec2{
			westEntity.Entity: {X: -8}, replacement.Entity: {X: 10},
		})
	})
	waitFor(t, ctx, "Spatial tiles recover with a new source incarnation", func(probeCtx context.Context) error {
		current, err := tileCluster.Capabilities(probeCtx)
		if err != nil || current.InstanceID == tileCaps.InstanceID {
			return fmt.Errorf("new tile roster: %w", err)
		}
		if _, err := readTiles(probeCtx, tileCaps.InstanceID); err == nil {
			t.Fatal("old Studio session accepted a replacement Worker")
		}
		page, err := readTiles(probeCtx, current.InstanceID)
		if err != nil || page.Coverage != v1.TileCoverageComplete || len(page.Sources) != 2 || page.LogicalCount != 2 {
			return fmt.Errorf("expected reconciled tile coverage: %+v %w", page, err)
		}
		assertTileCounts(page, map[foundation.EntityID]foundation.Vec2{westEntity.Entity: {X: -8}, replacement.Entity: {X: 10}})
		return nil
	})

	// Simulate a full restart with only the directory's ID high-water mark intact.
	westProcess.stop()
	eastReplacementProcess.stop()
	directoryProcess.stop()
	client.CloseIdleConnections()
	directoryProcess = startService(t, work, "coordinator-replacement", coordinator, "-config", configPath, "-listen", addresses[0])
	waitHealthy(t, ctx, "coordinator replacement", client, directory, directoryProcess)
	startWorker("west-after-directory-restart", "west", addresses[1], west)
	startWorker("east-after-directory-restart", "east", addresses[2], east)
	newest := spawn(east, "post-restart", foundation.Vec2{X: 12}, "east")
	if newest.Entity <= max(westEntity.Entity, eastEntity.Entity, replacement.Entity) {
		t.Fatalf("directory restart reused an issued range: prior=%d,%d,%d newest=%d",
			westEntity.Entity, eastEntity.Entity, replacement.Entity, newest.Entity)
	}
	waitFor(t, ctx, "fresh cross-node view after restarting the cluster", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, map[foundation.EntityID]foundation.Vec2{newest.Entity: {X: 12}})
	})
}

func httpStatus(err error, status int) bool {
	var response *mesh.HTTPError
	return errors.As(err, &response) && response.Status == status
}

func waitHealthy(t *testing.T, ctx context.Context, name string, client *http.Client, endpoint string, process *serviceProcess) {
	t.Helper()
	waitFor(t, ctx, name+" health", func(probeCtx context.Context) error {
		select {
		case <-process.done:
			t.Fatalf("%s exited before becoming healthy: %v", name, process.waitErr)
		default:
		}
		return healthy(probeCtx, client, endpoint)
	})
}

func healthy(ctx context.Context, client *http.Client, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/healthz", nil)
	if err != nil {
		return err
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("health status %s", response.Status)
	}
	return nil
}

func waitFor(t *testing.T, ctx context.Context, name string, probe func(context.Context) error) {
	t.Helper()
	waitForWithin(t, ctx, name, 12*time.Second, probe)
}

func waitForWithin(t *testing.T, ctx context.Context, name string, timeout time.Duration, probe func(context.Context) error) {
	t.Helper()
	deadline, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := probe(deadline); err != nil {
			select {
			case <-deadline.Done():
				t.Fatalf("%s: %v", name, err)
			case <-ticker.C:
			}
		} else {
			return
		}
	}
}

func reserveAddresses(t *testing.T) [3]string {
	t.Helper()
	var addresses [3]string
	for i := range addresses {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		addresses[i] = listener.Addr().String()
	}
	return addresses
}

func buildServices(t *testing.T, ctx context.Context, root, work string) (coordinator, world string) {
	t.Helper()
	bin := filepath.Join(work, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	build := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/coordinatord", "./cmd/worldd")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mesh processes: %v\n%s", err, output)
	}
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	return filepath.Join(bin, "coordinatord"+suffix), filepath.Join(bin, "worldd"+suffix)
}

type serviceProcess struct {
	command *exec.Cmd
	done    chan struct{}
	waitErr error
}

func startService(t *testing.T, work, name, executable string, args ...string) *serviceProcess {
	t.Helper()
	logPath := filepath.Join(work, name+".log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	command := exec.Command(executable, args...)
	command.Stdout = log
	command.Stderr = log
	process := &serviceProcess{command: command, done: make(chan struct{})}
	if err := command.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	go func() {
		process.waitErr = command.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		process.stop()
		if t.Failed() {
			file, err := os.Open(logPath)
			if err != nil {
				return
			}
			defer file.Close()
			raw, _ := io.ReadAll(io.LimitReader(file, 32<<10))
			t.Logf("%s logs:\n%s", name, raw)
		}
	})
	return process
}

func (p *serviceProcess) stop() {
	_ = p.command.Process.Kill()
	<-p.done
}

func readStudioWorldOverview(ctx context.Context, server *httptest.Server, world foundation.WorldID, instance string) (v1.WorldOverview, int, error) {
	values := url.Values{"world": {string(world)}, "instance": {instance}}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/studio/v1/worlds/overview?"+values.Encode(), nil)
	if err != nil {
		return v1.WorldOverview{}, 0, err
	}
	response, err := server.Client().Do(request)
	if err != nil {
		return v1.WorldOverview{}, 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return v1.WorldOverview{}, response.StatusCode, nil
	}
	var overview v1.WorldOverview
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&overview); err != nil {
		return overview, response.StatusCode, err
	}
	if !overview.Matches(world, instance) {
		return overview, response.StatusCode, fmt.Errorf("invalid World overview: %+v", overview)
	}
	return overview, response.StatusCode, nil
}
