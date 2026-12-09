package integration_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	"distributed_world_engine/internal/transporttls"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestActualWorldPopulationAcrossSpaces(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 65*time.Second)
	defer stop()
	layout := func(id foundation.SpaceID) world.SpaceConfig {
		return world.SpaceConfig{ID: id, Cell: foundation.CellID(id), Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: -512, Y: -128}, Max: foundation.Vec2{X: 512, Y: 128},
		}, ChunkSize: 16, IndexSize: 8, TickInterval: 50 * time.Millisecond, EventLimit: 8}
	}
	first, second := layout("east"), layout("west")
	first.SpatialTileDepth = 4
	kernel, err := world.New(world.Config{ID: "population-world", Spaces: []world.SpaceConfig{first, second}})
	if err != nil {
		t.Fatal(err)
	}
	east, _ := kernel.Space(first.ID)
	west, _ := kernel.Space(second.ID)
	spawn := func(space *world.Space, count, moving int) {
		t.Helper()
		for index := 0; index < count; index++ {
			spec := entity.Spec{Kind: "population", Position: foundation.Vec2{X: float64(index%512 - 256), Y: float64(index/512 - 10)}}
			if index < moving {
				spec.Velocity = foundation.Vec2{X: 1}
			}
			if _, err := space.Spawn(ctx, spec); err != nil {
				t.Fatal(err)
			}
		}
	}
	spawn(east, 600, 1)
	spawn(west, 400, 0)
	backend, err := local.New(kernel, "population-test")
	if err != nil {
		t.Fatal(err)
	}
	cert, key, ca, readerCert, readerKey, browserTLS := testtls.Issue(t)
	dir := t.TempDir()
	write := func(name string, body []byte) string {
		t.Helper()
		filename := filepath.Join(dir, name)
		if err := os.WriteFile(filename, body, 0o600); err != nil {
			t.Fatal(err)
		}
		return filename
	}
	const developerToken = "test-world-population-local-developer"
	const viewerToken = "test-world-population-local-viewer"
	grants := []map[string]any{}
	for _, credential := range []struct{ id, role, token string }{
		{"developer", "Developer", developerToken}, {"viewer", "Viewer", viewerToken},
	} {
		hash := sha256.Sum256([]byte(credential.token))
		grants = append(grants, map[string]any{"id": credential.id, "role": credential.role,
			"worlds": []string{string(kernel.ID())}, "tokenSha256": hex.EncodeToString(hash[:])})
	}
	policy, err := json.Marshal(map[string]any{"principals": grants})
	if err != nil {
		t.Fatal(err)
	}
	server, listener, err := (managementhttp.Settings{Mode: "production", AccessFile: write("access.json", policy),
		CertFile: cert, KeyFile: key, ClientCA: ca}).Prepare("127.0.0.1:0", backend)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
	defer func() {
		_ = server.Close()
		if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()
	settings := managementhttp.ClientSettings{Origin: "https://" + listener.Addr().String(), CAFile: ca, CertFile: readerCert, KeyFile: readerKey,
		TokenFile: write("developer.token", []byte(developerToken))}
	connect := func(settings managementhttp.ClientSettings) *v1.Client {
		t.Helper()
		client, closeClient, err := settings.Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeClient)
		return client
	}
	reader := connect(settings).WithInstance(backend.InstanceID())
	caps, err := reader.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.WorldOverviewQuery) {
		t.Fatalf("world overview capability: %v %v", caps.Queries, err)
	}
	report, err := reader.WorldOverview(ctx, kernel.ID())
	if err != nil || report.KnownCount != 1000 || report.Coverage != v1.TileCoverageComplete || len(report.Spaces) != 2 ||
		report.Spaces[0].SpaceID != first.ID || report.Spaces[0].LogicalCount != 600 ||
		report.Spaces[0].ScheduledMovers == nil || *report.Spaces[0].ScheduledMovers != 1 ||
		report.Spaces[1].SpaceID != second.ID || report.Spaces[1].LogicalCount != 400 ||
		report.Spaces[1].ScheduledMovers == nil || *report.Spaces[1].ScheduledMovers != 0 {
		t.Fatalf("incorrect live Space samples: %+v %v", report, err)
	}
	tileQuery := v1.TileQuery{World: kernel.ID(), Space: first.ID, Width: 1, Height: 1}
	tile, err := reader.SpatialTiles(ctx, tileQuery)
	if err != nil || tile.LogicalCount != report.Spaces[0].LogicalCount {
		t.Fatalf("independent actual east Tile count: %+v %v", tile, err)
	}
	viewerSettings := settings
	viewerSettings.TokenFile = write("viewer.token", []byte(viewerToken))
	viewer := connect(viewerSettings)
	limited, err := viewer.Capabilities(ctx)
	if err != nil || slices.Contains(limited.Queries, v1.WorldOverviewQuery) {
		t.Fatalf("Viewer discovered aggregate capability: %+v %v", limited, err)
	}
	for _, check := range []struct {
		reader *v1.Client
		world  foundation.WorldID
	}{{viewer, kernel.ID()}, {reader, "outside"}, {reader.WithInstance("previous-runtime"), kernel.ID()}} {
		if _, err := check.reader.WorldOverview(ctx, check.world); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("wrong authority for overview was accepted: %v", err)
		}
	}
	spawn(west, 7, 0)
	report, err = reader.WorldOverview(ctx, kernel.ID())
	if err != nil || report.KnownCount != 1007 || report.Spaces[1].LogicalCount != 407 {
		t.Fatalf("post-spawn count: %+v %v", report, err)
	}

	if os.Getenv("WF_STUDIO_WORLD_POPULATION_BROWSER") == "1" {
		command := exec.CommandContext(ctx, "go", "run", "./cmd/wfctl", "worlds", "overview", "-all-spaces",
			"-runtime", settings.Origin, "-ca-file", ca, "-client-cert-file", readerCert, "-client-key-file", readerKey,
			"-token-file", settings.TokenFile, "-world", string(kernel.ID()), "-instance", backend.InstanceID())
		command.Dir = "../.."
		output, err := command.CombinedOutput()
		var cli v1.WorldOverview
		if err != nil || json.Unmarshal(output, &cli) != nil || cli.KnownCount != 1007 {
			t.Fatalf("wfctl failed against the actual World: %v %s", err, output)
		}
		runWorldPopulationBrowser(t, ctx, cert, key, settings, browserTLS)
	}
	t.Log("real World includes 600 east and 407 west logical entities; an independent tile root confirmed the east count")
}

func runWorldPopulationBrowser(t *testing.T, ctx context.Context, cert, key string, source managementhttp.ClientSettings, browser *tls.Config) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := sha256.Sum256(browser.Certificates[0].Certificate[0])
	production, err := studio.NewProduction(ctx, studio.ProductionConfig{CertFile: cert, KeyFile: key, ClientCA: source.CAFile,
		Connections: []studio.ProductionConnection{{ID: "population", Label: "World populations", ClientSettings: source}},
		Principals: []studio.ProductionPrincipal{{ID: "developer", Role: "Developer", CertificateSHA256: hex.EncodeToString(fingerprint[:]),
			Connections: []string{"population"}}},
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer production.Close()
	server := httptest.NewUnstartedServer(production.Handler(http.FileServer(http.Dir(filepath.Join(root, "web/studio/dist")))))
	server.TLS = production.TLSConfig
	server.StartTLS()
	defer server.Close()
	destination := t.TempDir()
	if configured := os.Getenv("WF_STUDIO_WORLD_POPULATION_ARTIFACTS"); configured != "" {
		destination = filepath.Join(configured, filepath.Base(filepath.Dir(destination)))
	}
	command := exec.CommandContext(ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--",
		"tests/world-population.spec.ts", "--workers=1", "--output="+destination)
	command.Dir = root
	command.Env = append(os.Environ(), "WF_STUDIO_WORLD_POPULATION_ORIGIN="+server.URL,
		"WF_STUDIO_WORLD_POPULATION_CERT="+source.CertFile, "WF_STUDIO_WORLD_POPULATION_KEY="+source.KeyFile)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("real Chromium did not render the authenticated World overview: %v %s", err, output)
	}
	t.Logf("World population E2E: %s", output)
}

type populationTickGate struct {
	entered chan struct{}
	release chan struct{}
}

func (g populationTickGate) Blocks(_, _ foundation.Vec2) bool {
	close(g.entered)
	<-g.release
	return false
}

func TestWorldPopulationReportsMissingSpaceAndRecoversAfterActualTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	gate := populationTickGate{make(chan struct{}), make(chan struct{})}
	var release sync.Once
	unblock := func() { release.Do(func() { close(gate.release) }) }
	defer unblock()
	layout := func(id foundation.SpaceID) world.SpaceConfig {
		return world.SpaceConfig{ID: id, Cell: foundation.CellID(id), Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10},
		}, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8}
	}
	first, second := layout("ready"), layout("busy")
	second.MotionConstraint = gate
	kernel, err := world.New(world.Config{ID: "independent-samples", Spaces: []world.SpaceConfig{first, second}})
	if err != nil {
		t.Fatal(err)
	}
	ready, _ := kernel.Space(first.ID)
	busy, _ := kernel.Space(second.ID)
	if _, err := ready.Spawn(ctx, entity.Spec{Kind: "ready"}); err != nil {
		t.Fatal(err)
	}
	if _, err := busy.Spawn(ctx, entity.Spec{Kind: "busy", Velocity: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "independent-sample-test")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := busy.Step(ctx)
		done <- err
	}()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("actual Space tick did not acquire its write lock")
	}
	partial, err := backend.WorldOverview(ctx, kernel.ID())
	if err != nil || !partial.Matches(kernel.ID(), backend.InstanceID()) || partial.Coverage != v1.TileCoveragePartial ||
		partial.KnownCount != 1 || !slices.Equal(partial.MissingSpaces, []foundation.SpaceID{"busy"}) ||
		len(partial.Spaces) != 1 || partial.Spaces[0].SpaceID != "ready" {
		t.Fatalf("awaited Space should be missing, not empty: %+v %v", partial, err)
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	after, err := backend.WorldOverview(ctx, kernel.ID())
	if err != nil || !after.Matches(kernel.ID(), backend.InstanceID()) || after.Coverage != v1.TileCoverageComplete ||
		after.KnownCount != 2 || len(after.MissingSpaces) != 0 {
		t.Fatalf("full counts did not recover from the actual tick: %+v %v", after, err)
	}
}
