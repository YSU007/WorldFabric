package distributed_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
)

func TestProductionStudioSeparatesTwoDurableClusters(t *testing.T) {
	browserEnabled := os.Getenv("WF_STUDIO_MULTI_CLUSTER_BROWSER") == "1"
	alpha := startAuthorityCluster(t)
	beta := startAuthorityCluster(t)
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(alpha.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	launchWorker := func(cluster *authorityCluster, label string, worker foundation.NodeID,
		settings managementhttp.ClientSettings, access string,
	) *serviceProcess {
		return cluster.startWorkerAtStore(label, worker, cluster.store, "-management-listen", strings.TrimPrefix(settings.Origin, "https://"),
			"-management-mode", "production", "-management-access-file", access, "-management-cert-file", cert,
			"-management-key-file", key, "-management-client-ca-file", ca, "-management-traces="+strconv.FormatBool(browserEnabled))
	}
	securedWorkers := func(cluster *authorityCluster, group string) ([]managementhttp.ClientSettings, uint64) {
		t.Helper()
		groupSettings := make([]managementhttp.ClientSettings, 0, 2)
		addresses := authorityAddresses(t, 2)
		cluster.westProcess.stop()
		cluster.eastProcess.stop()
		var clusterID uint64
		for i, worker := range []foundation.NodeID{"west", "east"} {
			var secret [32]byte
			if _, err := rand.Read(secret[:]); err != nil {
				t.Fatal(err)
			}
			token := hex.EncodeToString(secret[:])
			name := group + "-" + string(worker)
			digest := sha256.Sum256([]byte(token))
			raw, err := json.Marshal(map[string]any{"principals": []map[string]any{{
				"id": name, "role": "Developer", "tokenSha256": hex.EncodeToString(digest[:]), "worlds": []foundation.WorldID{cluster.config.World},
			}}})
			if err != nil {
				t.Fatal(err)
			}
			access := write(name+".access.json", raw)
			settings := managementhttp.ClientSettings{Origin: "https://" + addresses[i], TokenFile: write(name+".token", []byte(token)),
				CAFile: ca, CertFile: clientCert, KeyFile: clientKey}
			process := launchWorker(cluster, name, worker, settings, access)
			if worker == "west" {
				cluster.westProcess = process
			} else {
				cluster.eastProcess = process
			}
			client, closeIdle, err := settings.Connect()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(closeIdle)
			check, err := client.Storage(cluster.ctx, cluster.config.World, cluster.config.Space)
			if err != nil || check.Membership == nil || check.Membership.ClusterID == 0 || check.Divergent ||
				(i > 0 && clusterID != check.Membership.ClusterID) {
				t.Fatalf("storage provenance unavailable for %s: %+v %v", name, check, err)
			}
			clusterID = check.Membership.ClusterID
			groupSettings = append(groupSettings, settings)
		}
		return groupSettings, clusterID
	}
	alphaWorkers, alphaStorage := securedWorkers(alpha, "alpha")
	betaWorkers, betaStorage := securedWorkers(beta, "beta")
	if alphaStorage == betaStorage {
		t.Fatal("the fixture requires two independent stores")
	}
	canonicalAlpha := alpha.spawn(alpha.west, "alpha-west", -8)
	canonicalBeta := beta.spawn(beta.west, "beta-west", -4)
	alpha.spawn(alpha.east, "alpha-east", 8)
	beta.spawn(beta.east, "beta-east", 4)
	if canonicalAlpha.Entity != canonicalBeta.Entity {
		t.Fatal("the fixture requires overlapping entity IDs")
	}

	fingerprint := sha256.Sum256(clientTLS.Certificates[0].Certificate[0])
	config := studio.ProductionConfig{
		CertFile: cert, KeyFile: key, ClientCA: ca,
		Connections: []studio.ProductionConnection{
			{ID: "alpha", Label: "Alpha Mesh", Workers: alphaWorkers, StorageCluster: alphaStorage},
			{ID: "beta", Label: "Beta Mesh", Workers: betaWorkers, StorageCluster: betaStorage},
			{ID: "mixed", Label: "Mismatched Mesh", Workers: []managementhttp.ClientSettings{alphaWorkers[0], betaWorkers[1]}, StorageCluster: alphaStorage},
		},
		Principals: []studio.ProductionPrincipal{{ID: "dual-viewer", Role: "Developer", CertificateSHA256: hex.EncodeToString(fingerprint[:]),
			Connections: []string{"alpha", "beta", "mixed"}}},
	}
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	settings := write("managed-clusters.json", raw)
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(root, "web/studio/.build/studiod")
	if !browserEnabled {
		binary = filepath.Join(alpha.work, "studiod")
		build := exec.CommandContext(alpha.ctx, "go", "build", "-o", binary, "./cmd/studiod")
		build.Dir = root
		if output, err := build.CombinedOutput(); err != nil {
			t.Fatalf("compile studiod: %v %s", err, output)
		}
	}
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	startService(t, alpha.work, "production-studio-clusters", binary, "-listen", address,
		"-production-config", settings, "-assets", filepath.Join(root, "web/studio/dist"))
	transport := &http.Transport{TLSClientConfig: clientTLS}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}

	query := func(ctx context.Context, path string, dest any) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/studio/v1"+path, nil)
		if err != nil {
			return 0, err
		}
		response, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer response.Body.Close()
		if dest != nil && response.StatusCode == http.StatusOK {
			return response.StatusCode, json.NewDecoder(response.Body).Decode(dest)
		}
		return response.StatusCode, nil
	}
	var a, b v1.Capabilities
	for name, capabilities := range map[string]*v1.Capabilities{"alpha": &a, "beta": &b} {
		waitFor(t, alpha.ctx, "production cluster "+name, func(ctx context.Context) error {
			status, err := query(ctx, "/capabilities?connection="+name, capabilities)
			if err != nil || status != http.StatusOK {
				return fmt.Errorf("discovery returned %d: %v", status, err)
			}
			return nil
		})
		if capabilities.Mode != "durable-mesh" || len(capabilities.EventSources) != 2 || len(capabilities.Control) != 0 ||
			!slices.Contains(capabilities.Queries, v1.WideViewportQuery) {
			t.Fatalf("wrong aggregate cluster capabilities: %+v", capabilities)
		}
	}
	if a.InstanceID == b.InstanceID || a.WorldID != b.WorldID || len(a.Spaces) != 1 || len(b.Spaces) != 1 {
		t.Fatalf("fixture requires separately scoped clusters in the same names: %+v %+v", a, b)
	}
	entityID := strconv.FormatUint(uint64(canonicalAlpha.Entity), 10)
	wide := func(scope url.Values, expectedStatus int) v1.Frame {
		t.Helper()
		observe := make(url.Values, len(scope)+2)
		for key, value := range scope {
			observe[key] = slices.Clone(value)
		}
		observe.Set("wide", "1")
		observe.Set("bounds", "-20,-20,20,20")
		address := "wss" + strings.TrimPrefix(origin, "https") + studio.Prefix + "/stream?" + observe.Encode()
		read, stop := context.WithTimeout(alpha.ctx, 5*time.Second)
		defer stop()
		socket, response, err := websocket.Dial(read, address, &websocket.DialOptions{HTTPClient: client,
			HTTPHeader: http.Header{"Origin": {origin}}})
		if expectedStatus != http.StatusSwitchingProtocols {
			if socket != nil {
				_ = socket.CloseNow()
			}
			if err == nil || response == nil || response.StatusCode != expectedStatus {
				t.Fatalf("wide stream refused with response %v and error %v, want HTTP %d", response, err, expectedStatus)
			}
			return v1.Frame{}
		}
		if err != nil {
			t.Fatal(err)
		}
		defer socket.CloseNow()
		socket.SetReadLimit(v1.MaxWidePayload)
		var frame v1.Frame
		if err := wsjson.Read(read, socket, &frame); err != nil {
			t.Fatal(err)
		}
		return frame
	}
	for _, target := range []struct {
		id   string
		caps v1.Capabilities
		x    float64
	}{{"alpha", a, -8}, {"beta", b, -4}} {
		scope := url.Values{"connection": {target.id}, "world": {string(target.caps.WorldID)}, "space": {string(target.caps.Spaces[0].ID)},
			"instance": {target.caps.InstanceID}}
		var detail v1.Detail
		status, err := query(alpha.ctx, "/entity/"+entityID+"?"+scope.Encode(), &detail)
		if err != nil || status != http.StatusOK || detail.ID != canonicalAlpha.Entity || detail.Position.X != target.x {
			t.Fatalf("cluster %s returned another scope's entity: %+v HTTP %d %v", target.id, detail, status, err)
		}
		frame := wide(scope, http.StatusSwitchingProtocols)
		if frame.Type != "snapshot" || frame.Snapshot == nil || frame.Snapshot.InstanceID != target.caps.InstanceID ||
			len(frame.Snapshot.Entities) != 2 || frame.Snapshot.Entities[0].ID != canonicalAlpha.Entity ||
			frame.Snapshot.Entities[0].Position.X != target.x || frame.Snapshot.Entities[1].Position.X != -target.x ||
			frame.Snapshot.ProjectionSequence != nil {
			t.Fatalf("cluster %s leaked an incorrect wide snapshot: %+v", target.id, frame)
		}
	}
	wide(url.Values{"connection": {"alpha"}, "world": {string(a.WorldID)}, "space": {string(a.Spaces[0].ID)},
		"instance": {b.InstanceID}}, http.StatusNotFound)
	t.Log("production mTLS wide baselines retained their separate backing stores and rejected a crossed instance")
	var failure v1.Capabilities
	if status, err := query(alpha.ctx, "/capabilities?connection=mixed", &failure); err != nil || status != http.StatusServiceUnavailable {
		t.Fatalf("a mixed backing store was accepted: %+v HTTP %d %v", failure, status, err)
	}
	t.Logf("two real storage clusters %d and %d preserved EntityID %s at independent positions; mixed configuration rejected",
		alphaStorage, betaStorage, entityID)

	checkBusinessIdentity := func() {
		t.Helper()
		var persisted []v1.Receipt
		for _, target := range []struct {
			cluster  *authorityCluster
			settings managementhttp.ClientSettings
		}{{alpha, alphaWorkers[0]}, {beta, betaWorkers[0]}} {
			move := moveRequest("shared-business-evidence", canonicalAlpha.Entity, -6)
			target.cluster.awaitCommand(target.cluster.west, move)
			read, closeIdle, err := target.settings.Connect()
			if err != nil {
				t.Fatal(err)
			}
			defer closeIdle()
			value, err := read.Receipt(alpha.ctx, a.WorldID, a.Spaces[0].ID, canonicalAlpha.Entity, move.ID)
			if err != nil || value.Event == nil || value.Event.EntityID != canonicalAlpha.Entity || value.Event.CommandID != move.ID {
				t.Fatalf("missing exact business record: %+v %v", value, err)
			}
			persisted = append(persisted, value)
		}
		if persisted[0].Event.ID == persisted[1].Event.ID {
			t.Fatal("same World, Space, Entity and Command in separate storage clusters shared a business record identity")
		}
		t.Logf("identical scoped command IDs yielded distinct persisted business records %s and %s", persisted[0].Event.ID, persisted[1].Event.ID)
	}
	if !browserEnabled {
		checkBusinessIdentity()
		return
	}
	const traceCommand = "alpha-trace-authorization"
	alpha.awaitCommand(alpha.west, moveRequest(traceCommand, canonicalAlpha.Entity, -8))
	west := alphaWorkers[0]
	search := exec.CommandContext(alpha.ctx, "go", "run", "./cmd/wfctl", "traces", "search",
		"-runtime", west.Origin, "-token-file", west.TokenFile, "-ca-file", west.CAFile,
		"-client-cert-file", west.CertFile, "-client-key-file", west.KeyFile, "-worker", "west", "-command", traceCommand)
	search.Dir = root
	result, err := search.Output()
	if err != nil {
		if stderr, ok := err.(*exec.ExitError); ok {
			t.Fatalf("independent wfctl Trace search: %v %s", err, stderr.Stderr)
		}
		t.Fatalf("independent wfctl Trace search: %v", err)
	}
	var associations v1.TraceAssociationPage
	if err := json.Unmarshal(result, &associations); err != nil || associations.SourceID != "west" ||
		associations.WorldID != a.WorldID || associations.SpaceID != a.Spaces[0].ID || len(associations.TraceIDs) == 0 {
		t.Fatalf("missing real Runtime Trace associations: %s, %v", result, err)
	}
	t.Logf("independent wfctl resolved native command %s through Management v1", traceCommand)
	logPath := filepath.Join(alpha.work, "production-cluster-browser.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	browserCtx, cancel := context.WithCancel(alpha.ctx)
	defer cancel()
	browser := exec.CommandContext(browserCtx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--output", filepath.Join(alpha.work, "production-browser"))
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+origin, "WF_STUDIO_CONTROL_CERT="+clientCert,
		"WF_STUDIO_CONTROL_KEY="+clientKey, "WF_STUDIO_CLUSTER_ENTITY="+entityID, "WF_STUDIO_MULTI_CLUSTER_FIXTURE="+alpha.work,
		"WF_STUDIO_CLUSTER_TRACE="+associations.TraceIDs[0])
	browser.Stdout, browser.Stderr = log, log
	if err := browser.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	var browserErr error
	go func() {
		browserErr = browser.Wait()
		close(finished)
	}()
	defer func() {
		cancel()
		<-finished
		if t.Failed() {
			output, _ := os.ReadFile(logPath)
			t.Logf("Production multi-cluster Chromium output: %s", output)
		}
	}()
	report := func(err error) {
		t.Helper()
		output, _ := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("Production multi-cluster browser: %v %s", err, output)
		}
		t.Logf("actual Studio browser: %s", output)
	}
	awaitBrowser := func(milestone string) {
		t.Helper()
		waitForWithin(t, browserCtx, "Production Chromium "+milestone, time.Minute, func(context.Context) error {
			select {
			case <-finished:
				report(browserErr)
				t.Fatalf("Chromium exited before milestone %s", milestone)
			default:
			}
			_, err := os.Stat(filepath.Join(alpha.work, milestone))
			return err
		})
	}

	awaitBrowser("production-alpha-live")
	alpha.westProcess.stop()
	awaitBrowser("production-alpha-unavailable")
	alpha.westProcess = launchWorker(alpha, "alpha-west-restarted", "west", alphaWorkers[0], filepath.Join(alpha.work, "alpha-west.access.json"))
	select {
	case <-finished:
		report(browserErr)
	case <-browserCtx.Done():
		report(browserCtx.Err())
	}
	checkBusinessIdentity()
}
