package distributed_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionWorldRosterCombinesDistinctDurableSpaces(t *testing.T) {
	primary := startAuthorityCluster(t, func(config *mesh.Config) {
		config.Space = "surface"
		config.SpatialTileDepth = 4
	})
	secondary := startAuthorityCluster(t, func(config *mesh.Config) {
		config.Space = "caverns"
		config.SpatialTileDepth = 4
	})
	cert, key, ca, clientCert, clientKey, authorizedTLS := testtls.Issue(t)
	_, _, limitedCA, limitedCert, limitedKey, limitedTLS := testtls.Issue(t)
	limitedTLS.RootCAs = authorizedTLS.RootCAs
	writeFile := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(primary.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	readFile := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	fingerprint := func(identity *tls.Config) string {
		hash := sha256.Sum256(identity.Certificates[0].Certificate[0])
		return hex.EncodeToString(hash[:])
	}
	roots := writeFile("studio-world-roster-ca.pem", append(readFile(ca), readFile(limitedCA)...))
	ports := authorityAddresses(t, 2)
	workerOptions := make([][]string, 2)
	var connections []studio.ProductionConnection
	for i, source := range []*authorityCluster{primary, secondary} {
		id := string(source.config.Space)
		token := []byte("local-world-roster-acceptance-" + id)
		file := writeFile(id+".token", token)
		digest := sha256.Sum256(token)
		policy, err := json.Marshal(map[string]any{"principals": []map[string]any{{
			"id": id, "role": "Developer", "worlds": []string{string(source.config.World)}, "tokenSha256": hex.EncodeToString(digest[:]),
		}}})
		if err != nil {
			t.Fatal(err)
		}
		accessFile := writeFile(id+".access.json", policy)
		workerOptions[i] = []string{"-management-listen", ports[i], "-management-committed-tiles",
			"-management-mode", "production", "-management-cert-file", cert, "-management-key-file", key,
			"-management-client-ca-file", ca, "-management-access-file", accessFile}
		source.westProcess.stop()
		source.westProcess = source.startWorkerAtStore(id+"-management", "west", source.store, workerOptions[i]...)
		connections = append(connections, studio.ProductionConnection{ID: id, Label: id,
			ClientSettings: managementhttp.ClientSettings{Origin: "https://" + ports[i], CAFile: ca, CertFile: clientCert,
				KeyFile: clientKey, TokenFile: file}})
	}
	surface := primary.spawn(primary.west, "surface-landmark", -8)
	cavern := secondary.spawn(secondary.west, "cavern-landmark", -6)
	secondary.spawn(secondary.east, "cavern-second", 8)
	if surface.Entity != cavern.Entity {
		t.Fatalf("fixture needs two independent Runtime allocations of the same ID: %d / %d", surface.Entity, cavern.Entity)
	}
	world := primary.config.World
	config := studio.ProductionConfig{CertFile: cert, KeyFile: key, ClientCA: roots, Connections: connections,
		WorldRosters: []studio.ProductionWorldRoster{{World: world, Sources: []studio.ProductionSpaceSource{
			{Connection: "surface", Space: "surface"}, {Connection: "caverns", Space: "caverns"},
		}}},
		Principals: []studio.ProductionPrincipal{
			{ID: "full-world", Role: "Developer", CertificateSHA256: fingerprint(authorizedTLS), Connections: []string{"surface", "caverns"}},
			{ID: "surface-only", Role: "Developer", CertificateSHA256: fingerprint(limitedTLS), Connections: []string{"surface"}},
		},
	}
	server, err := studio.NewProduction(primary.ctx, config, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	browserE2E := os.Getenv("WF_STUDIO_WORLD_ROSTER_E2E") == "1"
	var static http.Handler = http.NotFoundHandler()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if browserE2E {
		static = http.FileServer(http.Dir(filepath.Join(root, "web/studio/dist")))
	}
	web := httptest.NewUnstartedServer(server.Handler(static))
	web.TLS = server.TLSConfig
	web.StartTLS()
	defer web.Close()
	newClient := func(identity *tls.Config) *http.Client {
		transport := &http.Transport{TLSClientConfig: identity}
		t.Cleanup(transport.CloseIdleConnections)
		return &http.Client{Transport: transport, Timeout: 4 * time.Second}
	}
	authorized, limited := newClient(authorizedTLS), newClient(limitedTLS)
	get := func(ctx context.Context, client *http.Client, path string, input url.Values, output any) (int, error) {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, web.URL+"/studio/v1/"+path+"?"+input.Encode(), nil)
		if err != nil {
			return 0, err
		}
		response, err := client.Do(request)
		if err != nil {
			return 0, err
		}
		defer response.Body.Close()
		if output != nil && response.StatusCode == http.StatusOK {
			err = json.NewDecoder(response.Body).Decode(output)
		}
		return response.StatusCode, err
	}
	type discovery struct {
		v1.Capabilities
		WorldSpaceSources []studio.ProductionSpaceSource `json:"worldSpaceSources"`
	}
	discover := func(client *http.Client, id string) discovery {
		t.Helper()
		var result discovery
		status, err := get(primary.ctx, client, "capabilities", url.Values{"connection": {id}}, &result)
		if err != nil || status != http.StatusOK || result.InstanceID == "" {
			t.Fatalf("capabilities for %s: status=%d %+v %v", id, status, result, err)
		}
		return result
	}
	full, restricted, cave := discover(authorized, "surface"), discover(limited, "surface"), discover(authorized, "caverns")
	if len(full.WorldSpaceSources) != 2 || len(cave.WorldSpaceSources) != 2 || len(restricted.WorldSpaceSources) != 0 {
		t.Fatalf("World roster was missing or leaked: %+v / %+v / %+v", full.WorldSpaceSources, cave.WorldSpaceSources, restricted.WorldSpaceSources)
	}
	readOverview := func(ctx context.Context, client *http.Client, id, instance string) (v1.WorldOverview, int, error) {
		var result v1.WorldOverview
		status, err := get(ctx, client, "worlds/overview", url.Values{"connection": {id}, "instance": {instance}, "world": {string(world)}}, &result)
		if err == nil && status == http.StatusOK && !result.Matches(world, instance) {
			err = fmt.Errorf("invalid World report: %+v", result)
		}
		return result, status, err
	}
	var fullReport v1.WorldOverview
	waitFor(t, primary.ctx, "authorized World population covers both real Spaces", func(ctx context.Context) error {
		result, status, err := readOverview(ctx, authorized, "surface", full.InstanceID)
		if err != nil || status != http.StatusOK || result.KnownCount != 3 || len(result.Spaces) != 2 ||
			result.Spaces[0].SourceInstance != full.InstanceID || result.Spaces[1].SourceInstance != cave.InstanceID ||
			result.Spaces[0].SourceConnection != "surface" || result.Spaces[1].SourceConnection != "caverns" {
			return fmt.Errorf("unexpected World report: status=%d %+v %v", status, result, err)
		}
		fullReport = result
		return nil
	})
	own, status, err := readOverview(primary.ctx, limited, "surface", restricted.InstanceID)
	if err != nil || status != http.StatusOK || own.KnownCount != 1 || len(own.Spaces) != 1 ||
		len(own.MissingSpaces) != 0 || own.Spaces[0].SourceConnection != "" {
		t.Fatalf("restricted certificate accessed the other Space: status=%d %+v %v", status, own, err)
	}
	if _, status, err := readOverview(primary.ctx, limited, "caverns", cave.InstanceID); err != nil || status != http.StatusForbidden {
		t.Fatalf("unauthorized anchor unexpectedly responded: %d %v", status, err)
	}
	if _, status, err := readOverview(primary.ctx, authorized, "surface", cave.InstanceID); err != nil || status != http.StatusNotFound {
		t.Fatalf("wrong instance accepted as anchor: %d %v", status, err)
	}
	for _, want := range []struct{ connection, instance, kind string }{
		{"surface", full.InstanceID, "surface-landmark"}, {"caverns", cave.InstanceID, "cavern-landmark"},
	} {
		var entity v1.Detail
		id := strconv.FormatUint(uint64(surface.Entity), 10)
		status, err := get(primary.ctx, authorized, "entity/"+id, url.Values{"connection": {want.connection},
			"instance": {want.instance}, "world": {string(world)}, "space": {want.connection}}, &entity)
		if err != nil || status != http.StatusOK || entity.Kind != want.kind {
			t.Fatalf("same entity ID mixed Spaces: status=%d %+v %v", status, entity, err)
		}
	}
	secondary.westProcess.stop()
	waitFor(t, primary.ctx, "loss of a Space produces partial World coverage", func(ctx context.Context) error {
		lost, status, err := readOverview(ctx, authorized, "surface", full.InstanceID)
		if err != nil || status != http.StatusOK || lost.Coverage != v1.TileCoveragePartial ||
			lost.KnownCount != 1 || !slices.Equal(lost.MissingSpaces, []foundation.SpaceID{"caverns"}) {
			return fmt.Errorf("missing Space looked empty or affected the healthy sample: status=%d %+v %v", status, lost, err)
		}
		return nil
	})
	secondary.westProcess = secondary.startWorkerAtStore("caverns-recovered", "west", secondary.store, workerOptions[1]...)
	waitFor(t, primary.ctx, "World recovers with a new verified Space instance", func(ctx context.Context) error {
		recovered, status, err := readOverview(ctx, authorized, "surface", full.InstanceID)
		if err != nil || status != http.StatusOK || recovered.Coverage != v1.TileCoverageComplete || recovered.KnownCount != 3 ||
			len(recovered.Spaces) != 2 || recovered.Spaces[1].SourceInstance == cave.InstanceID ||
			recovered.Spaces[1].Revision < fullReport.Spaces[1].Revision {
			return fmt.Errorf("World overview did not recover from real process restart: status=%d %+v %v", status, recovered, err)
		}
		return nil
	})
	if browserE2E {
		output := filepath.Join(primary.work, "world-roster-browser")
		if configured := os.Getenv("WF_STUDIO_WORLD_ROSTER_ARTIFACTS"); configured != "" {
			output = filepath.Join(configured, filepath.Base(filepath.Dir(primary.work)), filepath.Base(primary.work))
		}
		command := exec.CommandContext(primary.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--workers=1", "--output="+output)
		command.Dir = root
		command.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+web.URL, "WF_STUDIO_WORLD_ROSTER_BROWSER=1",
			"WF_STUDIO_WORLD_ROSTER_CERT="+clientCert, "WF_STUDIO_WORLD_ROSTER_KEY="+clientKey,
			"WF_STUDIO_WORLD_ROSTER_LIMITED_CERT="+limitedCert, "WF_STUDIO_WORLD_ROSTER_LIMITED_KEY="+limitedKey,
			"WF_STUDIO_WORLD_ROSTER_ENTITY="+strconv.FormatUint(uint64(surface.Entity), 10))
		data, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("real browser World roster: %v %s", err, data)
		}
		t.Logf("real World roster Chromium: %s", data)
	}
	t.Log("two independent durable Space runtimes shared one configured logical World, with 3 entities and an independently verified partial roster")
}
