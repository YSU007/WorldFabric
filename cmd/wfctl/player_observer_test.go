package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/testtls"
	"distributed_world_engine/internal/transporttls"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
)

type playerObserverAudit struct {
	mu  sync.Mutex
	log bytes.Buffer
}

func (a *playerObserverAudit) Write(data []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.log.Write(data)
}

func (a *playerObserverAudit) String() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.log.String()
}

func TestWfctlPlayerObserverManagementOverMutualTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}}
	spaceConfig := world.SpaceConfig{ID: "map", Cell: "main", Bounds: bounds, ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 16, DebugObserverLimit: 1, SpatialTileDepth: 4, SpatialTileMovers: true, SpatialTileKinds: []string{"player", "npc"}}
	otherSpace := spaceConfig
	otherSpace.ID, otherSpace.Cell, otherSpace.SpatialTileMovers = "other", "other-cell", false
	kernel, err := world.New(world.Config{ID: "player-control", CaptureLifecycle: true, Spaces: []world.SpaceConfig{spaceConfig, otherSpace}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	runtime, err := profile.NewLocal(space, time.Unix(2000, 0))
	if err != nil {
		t.Fatal(err)
	}
	config := mmo.DefaultConfig()
	config.Bounds = bounds
	config.TickInterval = time.Second
	config.AOIRadius, config.AOIHysteresis, config.AOIMaxEntities = 5, 2, 4
	config.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 10, MaxEntities: 8}
	game, err := mmo.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	playerID, err := game.Join(ctx, profile.JoinRequest{Name: "CLI fixture"})
	if err != nil {
		t.Fatal(err)
	}
	guard, err := game.AddNPC(ctx, "guard", foundation.Vec2{X: 3})
	if err != nil {
		t.Fatal(err)
	}
	projection, err := game.OpenPlayerObservation(ctx, playerID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer projection.Close()
	captured, err := projection.Capture(ctx)
	if err != nil || len(captured.Visible) != 2 {
		t.Fatalf("actual projected membership: %+v (%v)", captured, err)
	}
	debugConfiguration := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 4, MaxEntities: 2, Enabled: true}
	debugObserver, err := space.NewDebugObserver(ctx, world.ObserverAnchor{}, debugConfiguration, func(world.EntityInspection) bool {
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	defer debugObserver.Close()
	debugConfiguration.Radius = 6
	debugSample, err := debugObserver.Configure(ctx, 1, &debugConfiguration)
	if err != nil || debugSample.ID != uint64(playerID) {
		t.Fatalf("expected separate Observer families with the same numeric ID: %+v (%v)", debugSample, err)
	}
	backend, err := local.NewWithProfile(kernel, local.ProfileOptions{Name: "mmo",
		PlayerObserver: local.PlayerObserverBinding{Space: "map", Inspection: game, Sample: projection}})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	write := func(name, data string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	principal := func(role, id, grant string) (string, string) {
		token := "wfctl-player-observer-fixture-" + id
		hash := sha256.Sum256([]byte(token))
		return write(id+".token", token), fmt.Sprintf(
			`{"id":%q,"role":%q,"tokenSha256":%q,"worlds":["player-control"],"control":[%s]}`,
			id, role, hex.EncodeToString(hash[:]), grant,
		)
	}
	operator, operatorConfig := principal("Operator", "writer", `"configure-player-observer"`)
	debugOperator, debugConfig := principal("Operator", "debug-only", `"debug-observer"`)
	developer, developerConfig := principal("Developer", "developer", "")
	viewer, viewerConfig := principal("Viewer", "viewer", "")
	access := write("access.json", `{"principals":[`+strings.Join([]string{operatorConfig, debugConfig, developerConfig, viewerConfig}, ",")+`]}`)
	cert, key, ca, clientCert, clientKey, _ := testtls.Issue(t)
	audit := &playerObserverAudit{}
	settings := managementhttp.Settings{Mode: "production", AccessFile: access, CertFile: cert, KeyFile: key, ClientCA: ca,
		AllowControl: true, AllowPlayerObservers: true, Logger: slog.New(slog.NewJSONHandler(audit, nil))}
	start := func(configuration managementhttp.Settings) string {
		t.Helper()
		server, listener, err := configuration.Prepare("127.0.0.1:0", backend)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- transporttls.Serve(server, listener) }()
		t.Cleanup(func() {
			_ = server.Close()
			if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Error(err)
			}
		})
		return "https://" + listener.Addr().String()
	}
	address := start(settings)
	readOnlySettings := settings
	readOnlySettings.AllowControl, readOnlySettings.AllowPlayerObservers = false, false
	readOnlyAddress := start(readOnlySettings)

	connect := func(endpoint, token string) *v1.Client {
		t.Helper()
		client, cleanup, err := (managementhttp.ClientSettings{Origin: endpoint, TokenFile: token,
			CAFile: ca, CertFile: clientCert, KeyFile: clientKey}).Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cleanup)
		return client.WithInstance(backend.InstanceID())
	}
	viewerClient := connect(address, viewer)
	caps, err := viewerClient.Capabilities(ctx)
	if err != nil || slices.Contains(caps.Queries, v1.PlayerObserverQuery) ||
		slices.Contains(caps.Queries, v1.PlayerObserverEventQuery) || slices.Contains(caps.Queries, v1.PlayerObserverMembershipQuery) ||
		slices.Contains(caps.Control, v1.PlayerObserverControlAction) || len(caps.Spaces[0].PlayerObserverEventSources) != 0 {
		t.Fatalf("Viewer capabilities: %+v (%v)", caps, err)
	}
	if _, err := viewerClient.PlayerObserver(ctx, "player-control", "map", playerID); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer inspection: %v", err)
	}
	historyQuery := v1.EventQuery{World: "player-control", Space: "map", PlayerObserverEntity: playerID}
	if _, err := viewerClient.Events(ctx, historyQuery); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer scoped event history: %v", err)
	}
	tileQuery := v1.TileQuery{World: "player-control", Space: "map", Kind: "npc", Width: 1, Height: 1}
	if slices.Contains(caps.Queries, v1.SpatialTileKindsQuery) || slices.Contains(caps.Queries, v1.SpatialTileKindCountsQuery) || len(caps.Spaces[0].SpatialTileKinds) != 0 {
		t.Fatalf("Viewer received diagnostic category metadata: %+v", caps)
	}
	if _, err := viewerClient.SpatialTiles(ctx, tileQuery); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer categorized tiles: %v", err)
	}
	groupedTiles := tileQuery
	groupedTiles.Kind, groupedTiles.GroupKind = "", true
	if _, err := viewerClient.SpatialTiles(ctx, groupedTiles); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer grouped kind counts: %v", err)
	}
	moverQuery := v1.TileQuery{World: "player-control", Space: "map", Population: v1.TileScheduledMovers, Width: 1, Height: 1}
	if slices.Contains(caps.Queries, v1.SpatialTileMoversQuery) || caps.Spaces[0].SpatialTileMovers {
		t.Fatalf("Viewer received private mover metadata: %+v", caps)
	}
	if _, err := viewerClient.SpatialTiles(ctx, moverQuery); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer mover query: %v", err)
	}
	if err := viewerClient.WatchSpatialTiles(ctx, moverQuery, func(v1.SpatialTileFrame, v1.SpatialTilePage) error {
		t.Fatal("Viewer received mover data")
		return nil
	}); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer mover stream: %v", err)
	}
	if slices.Contains(caps.Queries, v1.PlayerObserverDensityQuery) {
		t.Fatalf("Viewer received private Player Observer density capability: %+v", caps)
	}
	if _, err := viewerClient.PlayerObserverDensity(ctx, "player-control", "map"); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer density read: %v", err)
	}
	developerClient := connect(address, developer)
	developerCaps, err := developerClient.Capabilities(ctx)
	if err != nil || !slices.Contains(developerCaps.Queries, v1.PlayerObserverDensityQuery) ||
		!slices.Equal(developerCaps.Spaces[0].PlayerObserverEventSources, []foundation.NodeID{"local"}) ||
		len(developerCaps.Spaces[1].PlayerObserverEventSources) != 0 {
		t.Fatalf("Developer received incorrect Observer event sources: %+v (%v)", developerCaps, err)
	}
	density, err := developerClient.PlayerObserverDensity(ctx, "player-control", "map")
	if err != nil || density.OpenSessions != 1 || density.Unobserved != 0 || density.Centers.Total != 1 ||
		!density.Centers.OldestSampleAt.Equal(captured.SampledAt) || density.Centers.Unassigned != 0 {
		t.Fatalf("Developer did not receive the actual retained Player Observer center: %+v (%v)", density, err)
	}
	if _, err := developerClient.WithInstance("previous-instance").PlayerObserverDensity(ctx, "player-control", "map"); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("previous instance read: %v", err)
	}
	var densityOutput, densityFailure bytes.Buffer
	densityArgs := []string{"observers", "player-density", "-runtime", address, "-world", "player-control", "-space", "map",
		"-token-file", developer, "-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey}
	if code := run(ctx, densityArgs, &densityOutput, &densityFailure); code != 0 {
		t.Fatalf("wfctl density failed with %d: %s", code, densityFailure.String())
	}
	var densityResult v1.PlayerObserverDensity
	if err := json.Unmarshal(densityOutput.Bytes(), &densityResult); err != nil || densityResult.Centers.Total != 1 {
		t.Fatalf("wfctl density did not return the Runtime count: %+v (%v)", densityResult, err)
	}
	if !slices.Contains(developerCaps.Queries, v1.ObserverDensityRegionQuery) || slices.Contains(caps.Queries, v1.ObserverDensityRegionQuery) {
		t.Fatal("regional center statistics must be advertised only to authorized diagnostics clients")
	}
	region := foundation.Bounds{Min: foundation.Vec2{X: 1, Y: -2}, Max: foundation.Vec2{X: 2, Y: 2}}
	empty, err := developerClient.PlayerObserverDensityInRegion(ctx, "player-control", "map", region)
	if err != nil || empty.OpenSessions != 1 || empty.Unobserved != 0 || empty.Centers.Total != 0 ||
		empty.Centers.Region == nil || empty.Centers.Region.Bounds != region || empty.Centers.Region.Outside != 1 {
		t.Fatalf("out-of-region player center must remain fully observed: %+v (%v)", empty, err)
	}
	if _, err := viewerClient.PlayerObserverDensityInRegion(ctx, "player-control", "map", region); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("regional center data was visible to Viewer: %v", err)
	}
	densityOutput.Reset()
	densityFailure.Reset()
	if code := run(ctx, append(densityArgs, "-bounds", "1,-2,2,2"), &densityOutput, &densityFailure); code != 0 {
		t.Fatalf("wfctl regional Player density failed with %d: %s", code, densityFailure.String())
	}
	if err := json.Unmarshal(densityOutput.Bytes(), &densityResult); err != nil || densityResult.Centers.Region == nil ||
		densityResult.Centers.Region.Bounds != region || densityResult.Centers.Region.Outside != 1 {
		t.Fatalf("wfctl did not pin the requested Player density region: %+v (%v)", densityResult, err)
	}
	region.Min.X = -2
	debugRegion := v1.DebugObserverQuery{World: "player-control", Space: "map", Density: true, Region: &region}
	debugCenters, err := developerClient.DebugObservers(ctx, debugRegion)
	if err != nil || debugCenters.Density == nil || debugCenters.Density.Total != 1 ||
		debugCenters.Density.Region == nil || debugCenters.Density.Region.Bounds != region || debugCenters.Density.Region.Outside != 0 {
		t.Fatalf("regional Debug result: %+v (%v)", debugCenters.Density, err)
	}
	debugRegion.Density = false
	if _, err := developerClient.DebugObservers(ctx, debugRegion); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("regional bounds passed without the density mode: %v", err)
	}
	densityOutput.Reset()
	densityFailure.Reset()
	if code := run(ctx, append(densityArgs, "-bounds", "NaN,0,4,4"), &densityOutput, &densityFailure); code == 0 {
		t.Fatal("wfctl accepted invalid non-finite coordinates")
	}

	filtered, err := developerClient.SpatialTiles(ctx, tileQuery)
	if err != nil || filtered.EntityKind != "npc" || filtered.LogicalCount != 1 {
		t.Fatalf("Developer Runtime category: %+v (%v)", filtered, err)
	}
	if !slices.Contains(developerCaps.Queries, v1.SpatialTileKindCountsQuery) {
		t.Fatal("authorized discovery omitted grouped kind counts")
	}
	tileQuery.Space = "other"
	if separate, err := developerClient.SpatialTiles(ctx, tileQuery); err != nil || separate.LogicalCount != 0 {
		t.Fatalf("separate Space mixed category data: %+v (%v)", separate, err)
	}
	inspected, err := developerClient.PlayerObserver(ctx, "player-control", "map", playerID)
	if err != nil || inspected.Configuration.Revision != 1 {
		t.Fatalf("Developer inspection: %+v (%v)", inspected, err)
	}
	visible := []string{strconv.FormatUint(uint64(playerID), 10), strconv.FormatUint(uint64(guard), 10)}
	if sample := inspected.Membership; sample == nil || sample.Sequence != captured.Sequence || sample.Revision != 1 ||
		!sample.SampledAt.Equal(captured.SampledAt) || sample.DurationNS != uint64(captured.Duration) || !slices.Equal(sample.Visible, visible) {
		t.Fatalf("Management sample differs from the actual projection: %+v", sample)
	}
	target := v1.ControlScope{InstanceID: backend.InstanceID(), WorldID: "player-control", SpaceID: "map"}
	reset := v1.PlayerObserverCommand{Action: v1.ObserverReset, Entity: playerID, ExpectedRevision: 1}
	for name, client := range map[string]*v1.Client{
		"viewer": viewerClient, "debug-only": connect(address, debugOperator), "developer": developerClient,
	} {
		if _, err := client.ManagePlayerObserver(ctx, target, reset); !errors.Is(err, v1.ErrForbidden) {
			t.Errorf("%s player write: %v", name, err)
		}
	}
	readOnlyClient := connect(readOnlyAddress, operator)
	if caps, err := readOnlyClient.Capabilities(ctx); err != nil || slices.Contains(caps.Control, v1.PlayerObserverControlAction) || caps.PlayerObserverRequestRetries {
		t.Fatalf("read-only listener advertises player writes: %+v (%v)", caps, err)
	}
	if _, err := readOnlyClient.ManagePlayerObserver(ctx, target, reset); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("read-only listener player write: %v", err)
	}
	operatorClient := connect(address, operator)
	if caps, err := operatorClient.Capabilities(ctx); err != nil || !caps.PlayerObserverRequestRetries {
		t.Fatalf("authorized retry discovery: %+v %v", caps, err)
	}
	wrongScope := target
	wrongScope.SpaceID = "other"
	if _, err := operatorClient.ManagePlayerObserver(ctx, wrongScope, reset); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("unregistered Space player write: %v", err)
	}
	wrongScope = target
	wrongScope.WorldID = "another-world"
	if _, err := operatorClient.ManagePlayerObserver(ctx, wrongScope, reset); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("wrong World player write: %v", err)
	}

	entityText := strconv.FormatUint(uint64(playerID), 10)
	args := []string{"-runtime", address, "-token-file", operator,
		"-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
		"-instance", backend.InstanceID(), "-world", "player-control", "-space", "map"}
	assertConfigurationCounts := func(expectedUpdates, expectedRejections string) {
		t.Helper()
		rows, err := developerClient.Diagnostics(ctx, "player-control", "map")
		if err != nil {
			t.Fatal(err)
		}
		for name, want := range map[string]string{"observers.player.configuration.updates": expectedUpdates,
			"observers.player.configuration.rejections": expectedRejections} {
			if !slices.Contains(developerCaps.Diagnostics, name) || !slices.ContainsFunc(rows, func(row v1.Metric) bool {
				return row.Name == name && row.Value == want && row.Type == "counter" && row.Unit == "operation" &&
					row.Scope == "map" && row.Source == "profile.mmo" && row.InstanceID == caps.InstanceID && !row.SampledAt.IsZero()
			}) {
				t.Fatalf("invalid Runtime diagnostic for %s: %+v", name, rows)
			}
		}
		other, err := developerClient.Diagnostics(ctx, "player-control", "other")
		if err != nil || slices.ContainsFunc(other, func(row v1.Metric) bool {
			return strings.HasPrefix(row.Name, "observers.player.configuration.")
		}) {
			t.Fatalf("configuration metrics escaped their Space: %+v (%v)", other, err)
		}
	}
	assertConfigurationCounts("0", "0")
	var tileOutput, tileError bytes.Buffer
	var groupOutput, groupError bytes.Buffer
	if exit := run(ctx, append(append([]string{"worlds", "overview"}, args...), "-group-kinds"), &groupOutput, &groupError); exit != 0 {
		t.Fatalf("formal CLI grouped overview exit %d: %s", exit, groupError.String())
	}
	var grouped v1.SpatialTilePage
	if err := json.Unmarshal(groupOutput.Bytes(), &grouped); err != nil || grouped.KindCounts == nil ||
		grouped.LogicalCount != 2 || !slices.Contains(grouped.KindCounts.Kinds, v1.SpatialTileKindCount{Kind: "npc", Count: 1}) {
		t.Fatalf("formal CLI grouped overview: %+v %v", grouped, err)
	}
	if exit := run(ctx, append(append([]string{"worlds", "overview"}, args...), "-kind", "npc"), &tileOutput, &tileError); exit != 0 {
		t.Fatalf("wfctl world category exited %d: %s", exit, tileError.String())
	}
	var overview v1.SpatialTilePage
	if err := json.Unmarshal(tileOutput.Bytes(), &overview); err != nil || overview.EntityKind != "npc" || overview.LogicalCount != 1 {
		t.Fatalf("CLI Runtime category: %+v (%v)", overview, err)
	}
	if !slices.Contains(developerCaps.Queries, v1.SpatialTileMoversQuery) || !developerCaps.Spaces[0].SpatialTileMovers || developerCaps.Spaces[1].SpatialTileMovers {
		t.Fatalf("incorrect scheduled mover capability: %+v", developerCaps.Spaces)
	}
	if err := space.Apply(ctx, entity.Command{Target: guard, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 0.5}}); err != nil {
		t.Fatal(err)
	}
	var moverOutput, moverError bytes.Buffer
	if exit := run(ctx, append(append([]string{"worlds", "overview"}, args...), "-population", "scheduled-movers"), &moverOutput, &moverError); exit != 0 {
		t.Fatalf("formal CLI mover overview exit %d: %s", exit, moverError.String())
	}
	var moverPage v1.SpatialTilePage
	if err := json.Unmarshal(moverOutput.Bytes(), &moverPage); err != nil || moverPage.Population != v1.TileScheduledMovers || moverPage.LogicalCount != 1 {
		t.Fatalf("formal CLI mover overview: %+v %v", moverPage, err)
	}
	moverQuery.Space = "other"
	if _, err := developerClient.SpatialTiles(ctx, moverQuery); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("disabled mover index received data: %v", err)
	}
	if err := space.Apply(ctx, entity.Command{Target: guard, Kind: entity.SetVelocity}); err != nil {
		t.Fatal(err)
	}
	call := func(subcommand string, command ...string) v1.PlayerObserver {
		t.Helper()
		var out, stderr bytes.Buffer
		flags := append(append([]string{"observers", subcommand}, args...), command...)
		if exit := run(ctx, flags, &out, &stderr); exit != 0 {
			t.Fatalf("wfctl %s exited %d: %s", subcommand, exit, stderr.String())
		}
		var result v1.PlayerObserver
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	if result := call("player", "-entity", entityText); result.Configuration.Revision != 1 {
		t.Fatalf("CLI player: %+v", result)
	}
	change := fmt.Sprintf(`{"action":"configure","entityId":%q,"expectedRevision":"1","requestId":"configure-radius-2","override":{"radius":2,"hysteresis":0}}`, entityText)
	changeFile := write("update.json", change)
	if result := call("configure-player", "-request", changeFile); result.Replayed || result.Configuration.Revision != 2 || result.Configuration.Effective.Radius != 2 {
		t.Fatalf("CLI configured player: %+v", result)
	}
	if retried := call("configure-player", "-request", changeFile); !retried.Replayed || retried.Configuration.Revision != 2 || retried.Configuration.Effective.Radius != 2 {
		t.Fatalf("CLI did not recover its Runtime receipt: %+v", retried)
	}
	var retryCommand v1.PlayerObserverCommand
	if err := json.Unmarshal([]byte(change), &retryCommand); err != nil {
		t.Fatal(err)
	}
	if _, err := viewerClient.ManagePlayerObserver(ctx, target, retryCommand); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("key retry bypassed Viewer authorization: %v", err)
	}
	views, err := game.Observe(ctx, playerID, nil)
	if err != nil || len(views) != 1 || views[0].ID != playerID {
		t.Fatalf("actual MMO membership after CLI update: %+v (%v)", views, err)
	}
	if result := call("player", "-entity", entityText); result.Configuration.Revision != 2 || result.Membership == nil ||
		result.Membership.Revision != 1 || !slices.Equal(result.Membership.Visible, visible) {
		t.Fatalf("read advanced or mislabeled a previous projection: %+v", result)
	}
	actual, err := projection.Capture(ctx)
	if err != nil || len(actual.Visible) != 1 || len(actual.Left) != 1 || actual.Left[0] != guard {
		t.Fatalf("expected real membership transition: %+v (%v)", actual, err)
	}
	after := call("player", "-entity", entityText)
	if sample := after.Membership; sample == nil || sample.Revision != 2 || sample.Sequence != actual.Sequence ||
		sample.Left != 1 || sample.TransitionFrom == nil || !sample.TransitionFrom.Equal(captured.SampledAt) ||
		!slices.Equal(sample.Visible, []string{entityText}) {
		t.Fatalf("wfctl returned an incorrect fresh projection: %+v", after)
	}
	resynced, err := projection.Resync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result := call("player", "-entity", entityText); result.Membership == nil || !result.Membership.Reset ||
		result.Membership.Sequence != resynced.Sequence || result.Membership.Entered != 0 || result.Membership.Left != 0 ||
		result.Membership.TransitionFrom != nil ||
		!slices.Equal(result.Membership.Visible, []string{entityText}) {
		t.Fatalf("resync must report a complete baseline without transitions: %+v", result)
	}
	if _, err := operatorClient.ManagePlayerObserver(ctx, target, reset); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("stale operator update: %v", err)
	}
	assertConfigurationCounts("1", "1")
	totalReset := fmt.Sprintf(`{"action":"reset","entityId":%q,"expectedRevision":"2"}`, entityText)
	if result := call("reset-player", "-request", write("reset.json", totalReset)); result.Configuration.Revision != 3 || result.Configuration.Effective.Radius != 5 {
		t.Fatalf("CLI reset player: %+v", result)
	}
	for _, field := range []string{`"operation":"configure-player-observer"`, `"principal":"debug-only"`, `"expected_revision":2`, `"applied_revision":3`, `"receipt_replayed":true`} {
		if !strings.Contains(audit.String(), field) {
			t.Errorf("missing audit field %s\n%s", field, audit.String())
		}
	}
	// The authorized CLI calls use a real per-principal admission window.
	// Let that window expire before checking the independent event history.
	nextWindow := time.NewTimer(1100 * time.Millisecond)
	defer nextWindow.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-nextWindow.C:
	}
	var eventOut, eventError bytes.Buffer
	eventArgs := append(append([]string{"events", "watch"}, args...), "-pages", "1", "-player-observer", entityText)
	if exit := run(ctx, eventArgs, &eventOut, &eventError); exit != 0 {
		t.Fatalf("wfctl Player Observer events exited %d: %s", exit, eventError.String())
	}
	var history v1.EventPage
	if err := json.Unmarshal(eventOut.Bytes(), &history); err != nil || len(history.Events) != 3 {
		t.Fatalf("unexpected CLI observer history: %+v (%v)", history, err)
	}
	changes := []struct {
		kind      string
		revision  string
		previous  float64
		effective float64
		reason    string
	}{
		{"observer.configuration.changed", "2", 5, 2, ""},
		{"observer.configuration.rejected", "2", 0, 0, "revision_conflict"},
		{"observer.configuration.changed", "3", 2, 5, ""},
	}
	for i, event := range history.Events {
		want := changes[i]
		payload, _ := event.Payload.(map[string]any)
		if event.Type != want.kind || event.EntityID != playerID || payload["scope"] != "player_projection" ||
			payload["configurationRevision"] != want.revision || payload["observerEntity"] != entityText {
			t.Fatalf("event %d did not identify the Runtime Player Observer: %+v", i, event)
		}
		if want.reason != "" {
			if payload["reason"] != want.reason || payload["effectiveConfiguration"] != nil {
				t.Fatalf("rejection exposed an unapplied configuration: %+v", event)
			}
			continue
		}
		previous, _ := payload["previousConfiguration"].(map[string]any)
		effective, _ := payload["effectiveConfiguration"].(map[string]any)
		if previous["radius"] != want.previous || effective["radius"] != want.effective {
			t.Fatalf("native transition has incorrect configuration: %+v", event)
		}
	}
	historyQuery.After = history.Next
	if resumed, err := developerClient.Events(ctx, historyQuery); err != nil || len(resumed.Events) != 0 || len(resumed.Gap) != 0 {
		t.Fatalf("scoped event resume: %+v (%v)", resumed, err)
	}
	debugHistory, err := developerClient.Events(ctx, v1.EventQuery{
		World: target.WorldID, Space: target.SpaceID, DebugObserverID: debugSample.ID, Type: changes[0].kind,
	})
	if err != nil || len(debugHistory.Events) != 1 {
		t.Fatalf("Debug Observer history mixed with Player events: %+v (%v)", debugHistory, err)
	}
	publicHistory, err := viewerClient.Events(ctx, v1.EventQuery{World: target.WorldID, Space: target.SpaceID, Type: changes[0].kind})
	if err != nil || len(publicHistory.Events) != 3 {
		t.Fatalf("unscoped native events: %+v (%v)", publicHistory, err)
	}
	for _, event := range publicHistory.Events {
		payload, _ := event.Payload.(map[string]any)
		if payload["previousConfiguration"] != nil || payload["effectiveConfiguration"] != nil {
			t.Fatalf("unscoped history exposed diagnostic configuration: %+v", event)
		}
	}
	observation, err := game.OpenPlayerObservation(ctx, playerID, space.LifecycleJournal())
	if err != nil {
		t.Fatal(err)
	}
	defer observation.Close()
	if sample, err := observation.Capture(ctx); err != nil || len(sample.Entered) != 2 {
		t.Fatalf("actual diagnostic Player Observer projection: %+v (%v)", sample, err)
	}
	membershipQuery := v1.EventQuery{World: target.WorldID, Space: target.SpaceID, Type: "aoi.enter"}
	generic, err := viewerClient.Events(ctx, membershipQuery)
	if err != nil {
		t.Fatalf("Viewer generic event lookup: %v", err)
	}
	for _, event := range generic.Events {
		payload, _ := event.Payload.(map[string]any)
		if payload["scope"] == "player_projection" {
			t.Fatalf("unscoped Viewer received player membership: %+v", event)
		}
	}
	membershipQuery.PlayerObserverEntity = playerID
	if scoped, err := developerClient.Events(ctx, membershipQuery); err != nil || len(scoped.Events) != 2 {
		t.Fatalf("diagnostic reader did not receive actual player membership: %+v (%v)", scoped, err)
	}
	if strings.Contains(audit.String(), "wfctl-player-observer-fixture") {
		t.Fatal("audit leaked a token")
	}
}
