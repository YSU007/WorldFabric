package distributed_test

import (
	"bytes"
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

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionManagementExecutesScopedStickyAuthorityOffload(t *testing.T) {
	cluster := startAuthorityCluster(t, func(c *mesh.Config) {
		c.DurableStickyOwnership = true
		c.ScopedWorkIndex = true
		c.RevisionedWorkIndex = true
	})
	cluster.westProcess.stop()
	cert, key, ca, clientCert, clientKey, rawTLS := testtls.Issue(t)
	groups := []struct {
		id, role, action string
	}{
		{"offload", "Operator", v1.AuthorityOffloadAction},
		{"cancel-only", "Operator", v1.CancelTopologyAction},
		{"viewer", "Viewer", ""},
		{"ungranted-admin", "Administrator", ""},
		{"studio-read", "Developer", ""},
	}
	write := func(name string, contents []byte) string {
		t.Helper()
		path := filepath.Join(cluster.work, name)
		if err := os.WriteFile(path, contents, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	principals := make([]map[string]any, 0, len(groups))
	credentials := make(map[string]string)
	tokens := make(map[string]string)
	for _, group := range groups {
		token := "isolated-fixture-token-sticky-authority-" + group.id
		digest := sha256.Sum256([]byte(token))
		entry := map[string]any{"id": group.id, "role": group.role, "worlds": []string{string(cluster.config.World)},
			"tokenSha256": hex.EncodeToString(digest[:])}
		if group.action != "" {
			entry["control"] = []string{group.action}
		}
		principals = append(principals, entry)
		credentials[group.id] = write(group.id+".token", []byte(token))
		tokens[group.id] = token
	}
	data, err := json.Marshal(map[string]any{"principals": principals})
	if err != nil {
		t.Fatal(err)
	}
	policy := write("authority-offload.access.json", data)
	addresses := authorityAddresses(t, 2)
	origin := "https://" + addresses[0]
	start := func(name string, node foundation.NodeID, address string, enabled bool) *serviceProcess {
		t.Helper()
		args := []string{"-management-listen", address, "-management-mode", "production",
			"-management-access-file", policy, "-management-cert-file", cert,
			"-management-key-file", key, "-management-client-ca-file", ca}
		if enabled {
			args = append(args, "-management-control")
		}
		return cluster.startWorkerAtStore(name, node, cluster.store, args...)
	}
	cluster.westProcess = start("scoped-offload-west", "west", addresses[0], true)
	clients := make(map[string]*v1.Client)
	for _, group := range groups {
		client, cleanup, err := (managementhttp.ClientSettings{
			Origin: origin, TokenFile: credentials[group.id], CAFile: ca, CertFile: clientCert, KeyFile: clientKey,
		}).Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cleanup)
		clients[group.id] = client
		caps, err := client.Capabilities(cluster.ctx)
		if err != nil || (group.id == "offload" && !slices.Equal(caps.Control, []string{v1.AuthorityOffloadAction})) ||
			(group.id != "offload" && len(caps.Control) != 0) {
			t.Fatalf("%s discovered an incorrect set of control grants: %v, %v", group.id, caps.Control, err)
		}
	}
	allowed := clients["offload"]
	caps, err := allowed.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	scope := v1.ControlScope{WorldID: cluster.config.World, SpaceID: cluster.config.Space, InstanceID: caps.InstanceID}
	subject := cluster.spawn(cluster.west, "scoped-offload-entity", -8)
	target := v1.AuthorityOffloadTarget{EntityID: subject.Entity, SourceEpoch: subject.Epoch, TargetWorker: "east", TargetCell: "east"}
	request := v1.AuthorityOffloadRequest{AuthorityOffloadTarget: target, MigrationID: "management-offload-committed", Confirm: target}
	for _, role := range []string{"cancel-only", "viewer", "ungranted-admin"} {
		if _, err := clients[role].AuthorityOffload(cluster.ctx, scope, request); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("offload was not denied for %s: %v", role, err)
		}
	}
	wrong := scope
	wrong.InstanceID = "another-worker-generation"
	if _, err := allowed.AuthorityOffload(cluster.ctx, wrong, request); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("different instance scope was not denied: %v", err)
	}
	if _, err := allowed.Control(cluster.ctx, scope, v1.ControlRequest{
		Action: v1.CancelTopologyAction, Change: "another-action", Confirm: "another-action",
	}); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("offload grant authorized topology cancel: %v", err)
	}
	bad := request
	bad.Confirm.TargetCell = "west"
	raw := &http.Client{Transport: &http.Transport{TLSClientConfig: rawTLS}, Timeout: 3 * time.Second}
	defer raw.CloseIdleConnections()
	wire, err := json.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	values := url.Values{"instance": {scope.InstanceID}, "world": {string(scope.WorldID)}, "space": {string(scope.SpaceID)}}
	call, err := http.NewRequestWithContext(cluster.ctx, http.MethodPost, origin+v1.AuthorityOffloadPath+"?"+values.Encode(), bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	call.Header.Set("Content-Type", "application/json")
	call.Header.Set("Authorization", "Bearer "+tokens["offload"])
	answer, err := raw.Do(call)
	if err != nil {
		t.Fatal(err)
	}
	answer.Body.Close()
	if answer.StatusCode != http.StatusBadRequest || answer.Header.Get(v1.VersionHeader) != v1.Version {
		t.Fatalf("server did not reject mismatched confirmation: %d", answer.StatusCode)
	}
	_, store := failoverStore(t, cluster.config, []string{cluster.store})
	original, placement, err := store.GetActivePlacement(cluster.ctx, subject.Entity)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.InspectMigration(cluster.ctx, subject.Entity, authority.OffloadMigrationID(request.MigrationID)); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("rejected requests changed durable migration history: %v", err)
	}

	binary := filepath.Join(cluster.work, "wfctl-offload")
	build := exec.CommandContext(cluster.ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	cli := func(command v1.AuthorityOffloadRequest, code int) v1.AuthorityOffloadReceipt {
		t.Helper()
		entity := strconv.FormatUint(uint64(command.EntityID), 10)
		epoch := strconv.FormatUint(uint64(command.SourceEpoch), 10)
		var stderr bytes.Buffer
		run := exec.CommandContext(cluster.ctx, binary, "admin", v1.AuthorityOffloadAction, "-runtime", origin,
			"-token-file", credentials["offload"], "-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
			"-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID,
			"-migration-id", command.MigrationID, "-entity", entity, "-source-epoch", epoch,
			"-target-worker", string(command.TargetWorker), "-target-cell", string(command.TargetCell),
			"-confirm-entity", entity, "-confirm-source-epoch", epoch, "-confirm-target-worker", string(command.TargetWorker),
			"-confirm-target-cell", string(command.TargetCell))
		run.Stderr = &stderr
		output, err := run.Output()
		var exit *exec.ExitError
		if code == 0 && err != nil || code != 0 && (!errors.As(err, &exit) || exit.ExitCode() != code) {
			t.Fatalf("wfctl offload exit %d wanted; got %v, %s %s", code, err, output, stderr.String())
		}
		var receipt v1.AuthorityOffloadReceipt
		if err := json.Unmarshal(output, &receipt); err != nil || receipt.ControlScope != scope ||
			receipt.AuthorityOffloadTarget != command.AuthorityOffloadTarget || receipt.MigrationID != command.MigrationID ||
			receipt.RuntimeMigrationID != authority.OffloadMigrationID(command.MigrationID) {
			t.Fatalf("wrong CLI receipt: %+v %v", receipt, err)
		}
		return receipt
	}
	committed := cli(request, 0)
	if committed.Outcome != "committed" || committed.SourceWorker != "west" || committed.SourceCell != "west" ||
		committed.TargetEpoch != subject.Epoch+1 || committed.Revision <= 0 {
		t.Fatalf("expected confirmed durable authority transition: %+v", committed)
	}
	if repeated, err := allowed.AuthorityOffload(cluster.ctx, scope, request); err != nil || repeated != committed {
		t.Fatalf("first retry did not return the same durable receipt: %+v %v", repeated, err)
	}
	stale := request
	stale.MigrationID = "new-command-with-stale-epoch"
	if _, err := allowed.AuthorityOffload(cluster.ctx, scope, stale); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("new request using the old Epoch was not rejected: %v", err)
	}
	changed := request
	changed.TargetCell = "west"
	changed.Confirm = changed.AuthorityOffloadTarget
	if _, err := allowed.AuthorityOffload(cluster.ctx, scope, changed); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("modified retry did not preserve immutable migration parameters: %v", err)
	}
	arrived, currentPlacement, err := store.GetActivePlacement(cluster.ctx, subject.Entity)
	if err != nil || arrived.Authority.Node != "east" || arrived.Authority.Epoch != committed.TargetEpoch ||
		currentPlacement != placement || !reflect.DeepEqual(original.State, arrived.State) ||
		arrived.Fencing == original.Fencing {
		t.Fatalf("management transition disagreed with canonical placement or authority: %+v %v", arrived, err)
	}
	old := mesh.Identity{Node: original.Authority.Node, Incarnation: original.Authority.Incarnation}
	if _, err := store.Commit(cluster.ctx, old, original, authority.Update{State: original.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("former authority was not fenced: %v", err)
	}

	next := cluster.spawn(cluster.west, "scoped-offload-abort", -7)
	request.EntityID, request.SourceEpoch, request.MigrationID = next.Entity, next.Epoch, "management-offload-aborted"
	request.Confirm = request.AuthorityOffloadTarget
	cluster.eastProxy.rejectOffloadReady.Store(true)
	aborted := cli(request, 1)
	cluster.eastProxy.rejectOffloadReady.Store(false)
	if repeated, err := allowed.AuthorityOffload(cluster.ctx, scope, request); err != nil || repeated != aborted ||
		aborted.Outcome != "aborted" || aborted.Revision <= committed.Revision {
		t.Fatalf("refused Ready did not return an immutable aborted outcome: %+v %+v %v", aborted, repeated, err)
	}
	evidence, err := store.InspectMigration(cluster.ctx, next.Entity, aborted.RuntimeMigrationID)
	if err != nil || evidence.Evidence != authority.MigrationEvidenceTerminal || evidence.Revision != aborted.Revision {
		t.Fatalf("aborted receipt was not backed by the canonical migration report: %+v %v", evidence, err)
	}
	if result, err := allowed.Entity(cluster.ctx, scope.WorldID, scope.SpaceID, next.Entity); err != nil ||
		result.AuthorityWorker != "west" || result.Epoch != next.Epoch {
		t.Fatalf("aborted offload changed authority: %+v %v", result, err)
	}
	waitFor(t, cluster.ctx, "control audit outcomes", func(_ context.Context) error {
		content, err := os.ReadFile(filepath.Join(cluster.work, "scoped-offload-west.log"))
		if err != nil {
			return err
		}
		log := string(content)
		for _, token := range tokens {
			if strings.Contains(log, token) {
				return errors.New("audit leaked a fixture credential")
			}
		}
		entries := strings.Split(log, "\n")
		for _, outcome := range []struct {
			entity uint64
			status string
			result string
			rev    int64
		}{{uint64(subject.Entity), "200", "committed", committed.Revision},
			{uint64(next.Entity), "200", "aborted", aborted.Revision},
			{uint64(subject.Entity), "409", "", 0}} {
			if !slices.ContainsFunc(entries, func(line string) bool {
				return strings.Contains(line, "operation=offload-authority principal=offload") &&
					strings.Contains(line, "status="+outcome.status+" ") &&
					strings.Contains(line, fmt.Sprintf("entity=%d ", outcome.entity)) &&
					strings.Contains(line, "target_worker=east target_cell=") &&
					strings.Contains(line, "migration_id_sha256=") &&
					(outcome.result == "" || strings.Contains(line, fmt.Sprintf("outcome=%s revision=%d", outcome.result, outcome.rev)))
			}) {
				return fmt.Errorf("missing complete audit outcome for entity %d status %s", outcome.entity, outcome.status)
			}
		}
		if !slices.ContainsFunc(entries, func(line string) bool {
			return strings.Contains(line, "operation=offload-authority principal=cancel-only") && strings.Contains(line, "status=403")
		}) {
			return errors.New("missing action-specific denial audit")
		}
		return nil
	})

	if os.Getenv("WF_STUDIO_OFFLOAD_BROWSER") == "1" {
		cluster.eastProcess.stop()
		cluster.eastProcess = start("scoped-offload-east", "east", addresses[1], false)
		storage, err := clients["studio-read"].Storage(cluster.ctx, scope.WorldID, scope.SpaceID)
		if err != nil || storage.Membership == nil || storage.Membership.ClusterID == 0 || storage.Divergent {
			t.Fatalf("cannot pin the offload observation cluster to its store: %+v %v", storage, err)
		}
		browserSubject := cluster.spawn(cluster.west, "studio-scoped-offload", -6)
		runStudioOffloadBrowser(cluster, studioOffloadBrowser{
			upstream: origin, eastUpstream: "https://" + addresses[1], storageCluster: storage.Membership.ClusterID,
			serverCert: cert, serverKey: key, ca: ca, cert: clientCert, key: clientKey,
			readCredential: credentials["studio-read"], controlCredential: credentials["offload"],
			entity: strconv.FormatUint(uint64(browserSubject.Entity), 10), upstreamTLS: rawTLS,
		})
		result, err := allowed.Entity(cluster.ctx, scope.WorldID, scope.SpaceID, browserSubject.Entity)
		if err != nil || result.AuthorityWorker != "east" || result.Epoch != browserSubject.Epoch+1 || result.SpatialCell != "west" {
			t.Fatalf("browser authority result did not match actual persistent placement: %+v %v", result, err)
		}
	}
	cluster.westProcess.stop()
	cluster.westProcess = start("scoped-offload-read-only", "west", addresses[0], false)
	readonly, err := allowed.Capabilities(cluster.ctx)
	if err != nil || len(readonly.Control) != 0 || readonly.InstanceID == caps.InstanceID {
		t.Fatalf("read-only restart advertised control: %+v %v", readonly.Control, err)
	}
	scope.InstanceID = readonly.InstanceID
	if _, err := allowed.AuthorityOffload(cluster.ctx, scope, request); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("authenticated grant bypassed server read-only mode: %v", err)
	}
	t.Logf("production mTLS committed revision %d and aborted revision %d; CLI reported both durable receipts and authorization stayed action-scoped",
		committed.Revision, aborted.Revision)
}

type studioOffloadBrowser struct {
	upstream, eastUpstream                    string
	serverCert, serverKey, ca, cert, key      string
	readCredential, controlCredential, entity string
	storageCluster                            uint64
	upstreamTLS                               *tls.Config
}

func runStudioOffloadBrowser(c *authorityCluster, options studioOffloadBrowser) {
	c.t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		c.t.Fatal(err)
	}
	_, _, viewerCA, viewerCert, viewerKey, viewerTLS := testtls.Issue(c.t)
	viewerTLS.RootCAs = options.upstreamTLS.RootCAs
	readFile := func(path string) []byte {
		c.t.Helper()
		contents, err := os.ReadFile(path)
		if err != nil {
			c.t.Fatal(err)
		}
		return contents
	}
	trust := filepath.Join(c.work, "studio-offload-ca.pem")
	if err := os.WriteFile(trust, append(readFile(options.ca), readFile(viewerCA)...), 0o600); err != nil {
		c.t.Fatal(err)
	}
	fingerprint := func(tls *tls.Config) string {
		hash := sha256.Sum256(tls.Certificates[0].Certificate[0])
		return hex.EncodeToString(hash[:])
	}
	auditPath := filepath.Join(c.work, "studio-offload-audit.json")
	west := managementhttp.ClientSettings{Origin: options.upstream, CAFile: options.ca, CertFile: options.cert,
		KeyFile: options.key, TokenFile: options.readCredential}
	east := west
	east.Origin = options.eastUpstream
	config := studio.ProductionConfig{
		CertFile: options.serverCert, KeyFile: options.serverKey, ClientCA: trust,
		Connections: []studio.ProductionConnection{
			{ID: "sticky", Label: "Persistent Sticky", ControlTokenFile: options.controlCredential,
				AuditFile: auditPath, ClientSettings: west},
			{ID: "sticky-observation", Label: "Persistent Sticky cluster", StorageCluster: options.storageCluster,
				Workers: []managementhttp.ClientSettings{west, east}},
		},
		Principals: []studio.ProductionPrincipal{
			{ID: "authority-operator", Role: "Operator", CertificateSHA256: fingerprint(options.upstreamTLS),
				Connections: []string{"sticky", "sticky-observation"}, OffloadConnections: []string{"sticky"}},
			{ID: "legacy-operator", Role: "Operator", CertificateSHA256: fingerprint(viewerTLS),
				Connections: []string{"sticky"}, ControlConnections: []string{"sticky"}},
		},
	}
	payload, err := json.Marshal(config)
	if err != nil {
		c.t.Fatal(err)
	}
	configPath := filepath.Join(c.work, "studio-offload.json")
	if err := os.WriteFile(configPath, payload, 0o600); err != nil {
		c.t.Fatal(err)
	}
	address := authorityAddresses(c.t, 1)[0]
	origin := "https://" + address
	start := func(name string) *serviceProcess {
		return startService(c.t, c.work, name, filepath.Join(root, "web/studio/.build/studiod"), "-listen", address,
			"-production-config", configPath, "-assets", filepath.Join(root, "web/studio/dist"))
	}
	process := start("production-studio-offload")
	httpTransport := &http.Transport{TLSClientConfig: options.upstreamTLS}
	defer httpTransport.CloseIdleConnections()
	client := &http.Client{Transport: httpTransport, Timeout: 4 * time.Second}
	var caps v1.Capabilities
	readiness := func() {
		waitFor(c.t, c.ctx, "authority control discovery over Studio mTLS", func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/studio/v1/capabilities?connection=sticky", nil)
			if err != nil {
				return err
			}
			response, err := client.Do(req)
			if err != nil {
				return err
			}
			defer response.Body.Close()
			if err := json.NewDecoder(response.Body).Decode(&caps); err != nil {
				return err
			}
			if response.StatusCode != http.StatusOK || !slices.Equal(caps.Control, []string{v1.AuthorityOffloadAction}) {
				return fmt.Errorf("incorrect Studio controls: %d %+v", response.StatusCode, caps.Control)
			}
			return nil
		})
	}
	readiness()

	browser := exec.CommandContext(c.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--grep", "confirms and traces a Sticky authority offload")
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+origin, "WF_STUDIO_PRODUCTION_CONTROL=1",
		"WF_STUDIO_CONTROL_CERT="+options.cert, "WF_STUDIO_CONTROL_KEY="+options.key, "WF_STUDIO_OFFLOAD_ENTITY="+options.entity,
		"WF_STUDIO_OFFLOAD_VIEWER_CERT="+viewerCert, "WF_STUDIO_OFFLOAD_VIEWER_KEY="+viewerKey)
	if output, err := browser.CombinedOutput(); err != nil {
		c.t.Fatalf("real Production Sticky offload Chromium: %v %s", err, output)
	} else {
		c.t.Logf("real Production Sticky offload Chromium: %s", output)
	}
	query := url.Values{"connection": {"sticky"}, "instance": {caps.InstanceID},
		"world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)}}
	readAudit := func() (string, int64) {
		c.t.Helper()
		req, err := http.NewRequestWithContext(c.ctx, http.MethodGet, origin+"/studio/v1/admin/audit?"+query.Encode(), nil)
		if err != nil {
			c.t.Fatal(err)
		}
		response, err := client.Do(req)
		if err != nil {
			c.t.Fatal(err)
		}
		defer response.Body.Close()
		var audit []struct {
			ID        string                    `json:"eventId"`
			Principal string                    `json:"principal"`
			Action    string                    `json:"action"`
			Outcome   string                    `json:"outcome"`
			Revision  int64                     `json:"revision,string"`
			Target    v1.AuthorityOffloadTarget `json:"target"`
		}
		if err := json.NewDecoder(response.Body).Decode(&audit); err != nil || response.StatusCode != http.StatusOK ||
			len(audit) != 1 || audit[0].ID == "" || audit[0].Principal != "authority-operator" ||
			audit[0].Action != v1.AuthorityOffloadAction || audit[0].Outcome != "committed" || audit[0].Revision <= 0 ||
			strconv.FormatUint(uint64(audit[0].Target.EntityID), 10) != options.entity || audit[0].Target.TargetCell != "east" {
			c.t.Fatalf("Studio lost canonical operation audit evidence: %+v %v", audit, err)
		}
		return audit[0].ID, audit[0].Revision
	}
	event, revision := readAudit()
	process.stop()
	start("production-studio-offload-restarted")
	readiness()
	if id, rev := readAudit(); id != event || rev != revision {
		c.t.Fatalf("Studio restart changed audit evidence: %s/%d, originally %s/%d", id, rev, event, revision)
	}
	auditText := readFile(auditPath)
	for _, token := range []string{options.readCredential, options.controlCredential} {
		if bytes.Contains(auditText, readFile(token)) {
			c.t.Fatal("Studio audit disclosed an upstream bearer credential")
		}
	}
}
