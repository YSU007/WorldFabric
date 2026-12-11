package distributed_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionManagementDrainsAWorkerThroughDurableStagedMerge(t *testing.T) {
	cluster := startGeometryCluster(t)
	cluster.eastProcess.stop()
	cluster.westProcess.stop()
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	directory := cluster.work
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	var principals []map[string]any
	tokenFiles := make(map[string]string)
	for _, group := range []struct {
		id, role, control string
	}{
		{"drainer", "Operator", v1.NodeDrainAction},
		{"canceler", "Operator", v1.CancelTopologyAction},
		{"admin", "Administrator", ""},
		{"studio-read", "Developer", ""},
	} {
		token := "isolated-native-worker-drain-test-" + group.id
		digest := sha256.Sum256([]byte(token))
		entry := map[string]any{"id": group.id, "role": group.role, "worlds": []string{string(cluster.config.World)},
			"tokenSha256": hex.EncodeToString(digest[:])}
		if group.control != "" {
			entry["control"] = []string{group.control}
		}
		principals = append(principals, entry)
		tokenFiles[group.id] = write(group.id+".drain-token", []byte(token))
	}
	policy, err := json.Marshal(map[string]any{"principals": principals})
	if err != nil {
		t.Fatal(err)
	}
	policyPath := write("management-drain-policy.json", policy)
	addresses := authorityAddresses(t, 2)
	origin, westOrigin := "https://"+addresses[0], "https://"+addresses[1]
	base := []string{"-management-mode", "production",
		"-management-access-file", policyPath, "-management-cert-file", cert, "-management-key-file", key,
		"-management-client-ca-file", ca, "-management-traces"}
	eastFlags := append(slices.Clone(base), "-management-listen", addresses[0], "-management-control")
	westFlags := append(slices.Clone(base), "-management-listen", addresses[1])
	eastStore := cluster.store
	var publicationGate *etcdPutGate
	if os.Getenv("WF_STUDIO_DRAIN_RECOVERY_WRITER") == "1" {
		publicationGate = startMatchingEtcdPutGate(t, cluster.store, func(key string) bool {
			return strings.Contains(key, "/topology-changes/")
		}, 0, false)
		eastStore = publicationGate.endpoint
		defer publicationGate.allow()
	}
	cluster.eastProcess = startGeometryWorker(cluster, "management-drain-east", "east", cluster.east, eastStore, eastFlags...)
	cluster.westProcess = startGeometryWorker(cluster, "management-drain-west", "west", cluster.west, cluster.store, westFlags...)
	connect := func(origin, group string) *v1.Client {
		t.Helper()
		client, closeClient, err := (managementhttp.ClientSettings{Origin: origin, CAFile: ca, CertFile: clientCert,
			KeyFile: clientKey, TokenFile: tokenFiles[group]}).Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeClient)
		return client
	}
	primary := connect(origin, "drainer")
	west := connect(westOrigin, "studio-read")
	caps, err := primary.Capabilities(cluster.ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.NodeDrainAction}) {
		t.Fatalf("drain is missing or incorrectly coupled to another grant: %+v %v", caps, err)
	}
	scope := v1.ControlScope{WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID, InstanceID: caps.InstanceID}
	initial := cluster.topology(cluster.east)
	request := v1.NodeDrainRequest{
		RequestID: "retire-west-with-state",
		NodeDrainTarget: v1.NodeDrainTarget{ExpectedVersion: initial.Version,
			SourceWorker: "west", SourceCell: "west", TargetWorker: "east", TargetCell: "east"},
	}
	request.Confirm = request.NodeDrainTarget
	for _, user := range []string{"canceler", "admin"} {
		if _, err := connect(origin, user).NodeDrain(cluster.ctx, scope, request); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("%s obtained authorization for a separate action: %v", user, err)
		}
	}
	bad := request
	bad.Confirm.TargetCell = "west"
	if _, err := primary.NodeDrain(cluster.ctx, scope, bad); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("a mismatched confirmation was accepted: %v", err)
	}
	for _, bad := range []v1.NodeDrainRequest{
		{RequestID: "wrong-version", NodeDrainTarget: v1.NodeDrainTarget{
			ExpectedVersion: initial.Version + 1, SourceWorker: "west", SourceCell: "west", TargetWorker: "east", TargetCell: "east",
		}},
		{RequestID: "wrong-worker", NodeDrainTarget: v1.NodeDrainTarget{
			ExpectedVersion: initial.Version, SourceWorker: "unassigned", SourceCell: "west", TargetWorker: "east", TargetCell: "east",
		}},
	} {
		bad.Confirm = bad.NodeDrainTarget
		if _, err := primary.NodeDrain(cluster.ctx, scope, bad); !errors.Is(err, v1.ErrConflict) {
			t.Fatalf("invalid placement or stale version did not conflict: %v", err)
		}
	}
	if current := cluster.topology(cluster.east); !reflect.DeepEqual(current, initial) {
		t.Fatalf("denied control changed the actual topology: %+v", current)
	}

	entityID := cluster.spawn(cluster.west, "drain-movable", -10).Entity
	stateWrite := haCommand(entityID, "drain-state", "persistent-proof", "preserved")
	cluster.awaitCommand(cluster.west, stateWrite)
	timer := mesh.TimerRequest{ID: "drain-timer", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(entityID, "", "timer-proof", "scheduled").Command}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	store := geometryAuthorityStore(cluster)
	before, err := store.Get(cluster.ctx, entityID)
	if err != nil || len(before.Timers) != 1 {
		t.Fatalf("read authoritative state before drain: %+v %v", before, err)
	}

	cli := filepath.Join(directory, "wfctl-drain")
	build := exec.CommandContext(cluster.ctx, "go", "build", "-o", cli, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build independent wfctl: %v %s", err, output)
	}
	var publisherDone <-chan error
	if publicationGate != nil {
		done := make(chan error, 1)
		publisherDone = done
		publicationGate.armed.Store(true)
		go func() {
			defer publicationGate.allow()
			select {
			case <-publicationGate.reached:
			case <-cluster.ctx.Done():
				done <- cluster.ctx.Err()
				return
			}
			observe, cancel := context.WithTimeout(cluster.ctx, 8*time.Second)
			defer cancel()
			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			for {
				committed, err := store.Topology(observe)
				if err == nil && committed.Version == initial.Version+1 && committed.ChangeID != "" {
					done <- nil
					return
				}
				select {
				case <-observe.Done():
					done <- observe.Err()
					return
				case <-ticker.C:
				}
			}
		}()
	}
	var browserReceipt *v1.NodeDrainReceipt
	if os.Getenv("WF_STUDIO_DRAIN_BROWSER") == "1" {
		actual := runStudioDrainBrowser(cluster, studioDrainBrowser{
			upstream: origin, westUpstream: westOrigin, serverCert: cert, serverKey: key, ca: ca, cert: clientCert, key: clientKey,
			readCredential: tokenFiles["studio-read"], controlCredential: tokenFiles["drainer"],
			upstreamTLS: clientTLS, scope: scope, version: initial.Version,
		})
		browserReceipt = &actual
		request.RequestID = actual.RequestID
	}
	version := strconv.FormatUint(initial.Version, 10)
	args := []string{"admin", "drain-worker", "-runtime", origin, "-token-file", tokenFiles["drainer"],
		"-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
		"-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID,
		"-request-id", request.RequestID, "-expected-version", version,
		"-source-worker", "west", "-source-cell", "west", "-target-worker", "east", "-target-cell", "east",
		"-confirm", version + "/west/west/east/east", "-timeout", "12s"}
	output, err := exec.CommandContext(cluster.ctx, cli, args...).CombinedOutput()
	var receipt v1.NodeDrainReceipt
	if err != nil || json.Unmarshal(output, &receipt) != nil || receipt.Outcome != "drained" ||
		receipt.ControlScope != scope || receipt.TopologyVersion != initial.Version+1 || receipt.ChangeID == "" {
		t.Fatalf("wfctl did not confirm the authoritative staged drain: %v %s", err, output)
	}
	if browserReceipt != nil && *browserReceipt != receipt {
		t.Fatalf("independent CLI return differs from Browser's canonical receipt: %+v %+v", receipt, *browserReceipt)
	}
	if again, err := primary.NodeDrain(cluster.ctx, scope, request); err != nil || again != receipt {
		t.Fatalf("exact request replay changed the durable outcome: %+v %v", again, err)
	}
	after, err := store.Get(cluster.ctx, entityID)
	if err != nil || after.Authority.Node != "east" || after.Authority.Cell != "east" ||
		after.Authority.Entity != entityID || after.Authority.Epoch != before.Authority.Epoch+1 ||
		!reflect.DeepEqual(after.State, before.State) || !reflect.DeepEqual(after.Timers, before.Timers) {
		t.Fatalf("drain failed to preserve authoritative state, timer or epoch: %+v %v", after, err)
	}
	topology := cluster.topology(cluster.east)
	if topology.ChangeID != receipt.ChangeID || topology.Version != receipt.TopologyVersion ||
		len(topology.Assignments) != 1 || topology.Assignments[0].Node != "east" || topology.Assignments[0].Bounds != cluster.config.Bounds {
		t.Fatalf("durable topology still routes authority to the retired source: %+v", topology)
	}
	old := mesh.RoutedCommandV2{Authority: before.Authority, Fencing: before.Fencing,
		Request: haCommand(entityID, "drain-reject-old", "forbidden", "stale")}
	if err := mesh.Call(cluster.ctx, cluster.client, cluster.west, "/internal/v2/command", cluster.config.Secret, old, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old authority retained write access after drain: %v", err)
	}
	// The successful control issuer and the reconciler whose transaction
	// published the topology can be different Workers. Retain both sources
	// until the observed commit has been verified.
	native := v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID, Type: "topology.geometry.published", CorrelationID: receipt.ChangeID}
	westCaps, err := west.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	readers := []*v1.Client{primary.WithInstance(caps.InstanceID), west.WithInstance(westCaps.InstanceID)}
	var publication v1.Event
	waitFor(t, cluster.ctx, "matching native drain publication", func(ctx context.Context) error {
		var matching []v1.Event
		for _, reader := range readers {
			page, err := reader.Events(ctx, native)
			if err != nil {
				return err
			}
			if page.More || len(page.Gap) != 0 {
				return errors.New("a native publication source returned incomplete evidence")
			}
			matching = append(matching, page.Events...)
		}
		if len(matching) != 1 {
			return fmt.Errorf("expected one publication across both capable Workers, got %d", len(matching))
		}
		publication = matching[0]
		return nil
	})
	if publisherDone != nil {
		if err := <-publisherDone; err != nil || publication.SourceID != "west" {
			t.Fatalf("the alternate real Worker did not publish while East's write was held: %s %v", publication.SourceID, err)
		}
	}
	payload, _ := publication.Payload.(map[string]any)
	revision, _ := payload["revision"].(string)
	committed, err := strconv.ParseInt(revision, 10, 64)
	if publication.EventOrigin != v1.NativeRuntimeEvent || publication.CorrelationID != receipt.ChangeID ||
		publication.TopologyVersion != receipt.TopologyVersion || committed <= 0 || err != nil ||
		(publication.SourceID != "west" && publication.SourceID != "east") {
		t.Fatalf("native event does not describe the actual durable drain: %+v", publication)
	}
	cluster.westProcess.stop()
	if spawned := cluster.spawn(cluster.east, "after-west-retired", -12); spawned.Node != "east" {
		t.Fatalf("new work was routed to the retired source: %+v", spawned)
	}
	t.Logf("retired West at actual topology version %d, published by %s at revision %d, retained authority Epoch %d in East",
		receipt.TopologyVersion, publication.SourceID, committed, after.Authority.Epoch)
}

type studioDrainBrowser struct {
	upstream, westUpstream, serverCert, serverKey, ca, cert, key, readCredential, controlCredential string
	upstreamTLS                                                                                     *tls.Config
	scope                                                                                           v1.ControlScope
	version                                                                                         uint64
}

func runStudioDrainBrowser(cluster *authorityCluster, options studioDrainBrowser) v1.NodeDrainReceipt {
	t := cluster.t
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	_, _, legacyCA, legacyCert, legacyKey, legacyTLS := testtls.Issue(t)
	readFile := func(path string) []byte {
		t.Helper()
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return contents
	}
	write := func(name string, contents []byte) string {
		t.Helper()
		path := filepath.Join(cluster.work, name)
		if err := os.WriteFile(path, contents, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	fingerprint := func(connection *tls.Config) string {
		hash := sha256.Sum256(connection.Certificates[0].Certificate[0])
		return hex.EncodeToString(hash[:])
	}
	trust := write("drain-studio-ca.pem", append(readFile(options.ca), readFile(legacyCA)...))
	config := studio.ProductionConfig{
		CertFile: options.serverCert, KeyFile: options.serverKey, ClientCA: trust,
		Connections: []studio.ProductionConnection{{
			ID: "drain", Label: "Persistent adjacent Cells", ControlTokenFile: options.controlCredential,
			AuditFile: filepath.Join(cluster.work, "studio-drain-audit.json"),
			ClientSettings: managementhttp.ClientSettings{Origin: options.upstream, CAFile: options.ca, CertFile: options.cert,
				KeyFile: options.key, TokenFile: options.readCredential},
		}, {
			ID: "drain-observer-west", Label: "Observe West Worker",
			ClientSettings: managementhttp.ClientSettings{Origin: options.westUpstream, CAFile: options.ca, CertFile: options.cert,
				KeyFile: options.key, TokenFile: options.readCredential},
		}},
		Principals: []studio.ProductionPrincipal{
			{ID: "drain-operator", Role: "Operator", CertificateSHA256: fingerprint(options.upstreamTLS),
				Connections: []string{"drain", "drain-observer-west"}, DrainConnections: []string{"drain"}},
			{ID: "legacy-operator", Role: "Operator", CertificateSHA256: fingerprint(legacyTLS),
				Connections: []string{"drain"}, ControlConnections: []string{"drain"}},
		},
	}
	body, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := write("studio-drain.json", body)
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	start := func(name string) *serviceProcess {
		return startService(t, cluster.work, name, filepath.Join(root, "web/studio/.build/studiod"), "-listen", address,
			"-production-config", configPath, "-assets", filepath.Join(root, "web/studio/dist"))
	}
	process := start("studio-worker-drain")
	transport := &http.Transport{TLSClientConfig: options.upstreamTLS}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	readJSON := func(ctx context.Context, path string, target any) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
		if err != nil {
			return err
		}
		response, err := client.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("Studio returned HTTP %d", response.StatusCode)
		}
		return json.NewDecoder(response.Body).Decode(target)
	}
	waitForStudio := func() {
		waitFor(t, cluster.ctx, "explicit Studio worker-maintenance permission", func(ctx context.Context) error {
			var caps v1.Capabilities
			if err := readJSON(ctx, "/studio/v1/capabilities?connection=drain", &caps); err != nil {
				return err
			}
			if !slices.Equal(caps.Control, []string{v1.NodeDrainAction}) {
				return fmt.Errorf("Studio advertised incorrect drain permission: %+v", caps.Control)
			}
			return nil
		})
	}
	waitForStudio()
	browser := exec.CommandContext(cluster.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--output", filepath.Join(cluster.work, "browser-drain"), "--grep", "drains a Worker in Production")
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+origin, "WF_STUDIO_PRODUCTION_CONTROL=1",
		"WF_STUDIO_DRAIN_VERSION="+strconv.FormatUint(options.version, 10),
		"WF_STUDIO_CONTROL_CERT="+options.cert, "WF_STUDIO_CONTROL_KEY="+options.key,
		"WF_STUDIO_DRAIN_LEGACY_CERT="+legacyCert, "WF_STUDIO_DRAIN_LEGACY_KEY="+legacyKey)
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("real Production Worker drain Chromium: %v %s", err, output)
	} else {
		t.Logf("real Production Worker drain Chromium: %s", output)
	}

	query := url.Values{"connection": {"drain"}, "instance": {options.scope.InstanceID},
		"world": {string(options.scope.WorldID)}, "space": {string(options.scope.SpaceID)}}
	readAudit := func() (string, v1.NodeDrainReceipt) {
		t.Helper()
		var evidence []struct {
			ID              string             `json:"eventId"`
			Action          string             `json:"action"`
			Principal       string             `json:"principal"`
			Outcome         string             `json:"outcome"`
			Request         string             `json:"changeId"`
			Change          string             `json:"runtimeChangeId"`
			Target          v1.NodeDrainTarget `json:"drain"`
			TopologyVersion uint64             `json:"topologyVersion,string"`
		}
		err := readJSON(cluster.ctx, "/studio/v1/admin/audit?"+query.Encode(), &evidence)
		if err != nil || len(evidence) != 1 || evidence[0].ID == "" || evidence[0].Action != v1.NodeDrainAction ||
			evidence[0].Principal != "drain-operator" || evidence[0].Outcome != "drained" ||
			evidence[0].Target.SourceWorker != "west" || evidence[0].Target.TargetWorker != "east" ||
			evidence[0].TopologyVersion != options.version+1 {
			t.Fatalf("missing authenticated durable control evidence: %+v %v", evidence, err)
		}
		record := evidence[0]
		return record.ID, v1.NodeDrainReceipt{
			ControlScope: options.scope, NodeDrainTarget: record.Target, RequestID: record.Request, ChangeID: record.Change,
			Outcome: record.Outcome, TopologyVersion: record.TopologyVersion,
		}
	}
	id, receipt := readAudit()
	process.stop()
	start("studio-worker-drain-restarted")
	waitForStudio()
	if nextID, next := readAudit(); nextID != id || next != receipt {
		t.Fatalf("Studio restart lost the audit outcome: %+v", next)
	}
	return receipt
}
