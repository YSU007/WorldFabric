package distributed_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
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
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
)

func TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges(t *testing.T) {
	c := startGeometryCluster(t)
	gate := startEtcdPutGate(t, c.store, "/geometry-transition", 1, false)
	defer gate.allow()
	c.westProcess.stop()
	c.eastProcess.stop()
	middle := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "management-geometry-middle", "middle", middle, gate.endpoint)
	startGeometryWorker(c, "management-geometry-east", "east", c.east, gate.endpoint)

	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	const operatorToken = "production-test-operator-5fb4a44h7kz"
	const viewerToken = "production-test-viewer-b42b85zf6hc70"
	const studioReadToken = "production-test-studio-readaba4nz3sr"
	const testerToken = "production-test-tester-d264a4n7zs"
	const adminToken = "production-test-authorized-admin-04nz3sr"
	const ungrantedAdminToken = "production-test-ungranted-admin-a9zqu4n"
	digest := func(token string) string {
		hash := sha256.Sum256([]byte(token))
		return hex.EncodeToString(hash[:])
	}
	write := func(name string, input []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, input, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	config, err := json.Marshal(map[string]any{"principals": []map[string]any{
		{"id": "operator", "role": "Operator", "tokenSha256": digest(operatorToken), "worlds": []string{string(c.config.World)},
			"control": []string{v1.CancelTopologyAction}},
		{"id": "viewer", "role": "Viewer", "tokenSha256": digest(viewerToken), "worlds": []string{string(c.config.World)}},
		{"id": "studio-read", "role": "Developer", "tokenSha256": digest(studioReadToken), "worlds": []string{string(c.config.World)}},
		{"id": "tester", "role": "Tester", "tokenSha256": digest(testerToken), "worlds": []string{string(c.config.World)}},
		{"id": "administrator", "role": "Administrator", "tokenSha256": digest(adminToken), "worlds": []string{string(c.config.World)},
			"control": []string{v1.CancelTopologyAction}},
		{"id": "ungranted-admin", "role": "Administrator", "tokenSha256": digest(ungrantedAdminToken), "worlds": []string{string(c.config.World)}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	access := write("cancel-access.json", config)
	token := write("cancel-operator.token", []byte(operatorToken))
	studioRead := write("studio-read.token", []byte(studioReadToken))
	adminFile := write("cancel-admin.token", []byte(adminToken))
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	startControlWorker := func(name string, enabled bool) *serviceProcess {
		args := []string{"-mesh", c.configPath, "-node", "west", "-listen", strings.TrimPrefix(c.west, "http://"),
			"-advertise", c.west, "-directory", c.directory, "-store", gate.endpoint,
			"-management-listen", address, "-management-mode", "production", "-management-traces",
			"-management-access-file", access, "-management-cert-file", cert,
			"-management-key-file", key, "-management-client-ca-file", ca}
		if enabled {
			args = append(args, "-management-control")
		}
		process := startService(t, c.work, name, c.world, args...)
		waitHealthy(t, c.ctx, name, c.client, c.west, process)
		return process
	}
	west := startControlWorker("management-geometry-west", true)

	cliPath := filepath.Join(c.work, "wfctl-control")
	build := exec.CommandContext(c.ctx, "go", "build", "-o", cliPath, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	read, closeIdle, err := (managementhttp.ClientSettings{
		Origin: origin, TokenFile: token, CAFile: ca, CertFile: clientCert, KeyFile: clientKey,
	}).Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer closeIdle()
	caps, err := read.Capabilities(c.ctx)
	if err != nil || !slices.Contains(caps.Control, v1.CancelTopologyAction) {
		t.Fatalf("control is missing from capability discovery: %v %v", caps.Control, err)
	}
	scope := v1.ControlScope{WorldID: c.config.World, SpaceID: c.config.Space, InstanceID: caps.InstanceID}
	id := c.spawn(c.west, "manager-cancel-entity", -10).Entity
	rawClient := &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS}, Timeout: 2 * time.Second}
	defer rawClient.CloseIdleConnections()
	roleProof := haCommand(id, "management-role-trace", "authorization", "seed")
	c.awaitCommand(c.west, roleProof)
	var trace string
	waitFor(t, c.ctx, "real command trace ID for authorization tests", func(ctx context.Context) error {
		page, err := read.Events(ctx, v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID,
			Type: "command.committed", CommandID: roleProof.ID})
		if err != nil {
			return err
		}
		if len(page.Events) != 1 || page.Events[0].TraceID == "" {
			return errors.New("waiting for a trace-linked command")
		}
		trace = page.Events[0].TraceID
		return nil
	})
	readScope := url.Values{"world": {string(scope.WorldID)}, "space": {string(scope.SpaceID)}}.Encode()
	for _, subject := range []struct {
		name, token  string
		inspectTrace bool
		diagnostics  bool
	}{
		{"Viewer", viewerToken, false, false},
		{"Developer", studioReadToken, true, true},
		{"Tester", testerToken, false, true},
		{"Operator", operatorToken, false, true},
		{"Administrator", adminToken, true, true},
	} {
		for _, route := range []struct {
			path    string
			allowed bool
		}{
			{"/capabilities", true},
			{fmt.Sprintf("/entity/%d", id), true},
			{"/diagnostics", subject.diagnostics},
			{"/topology", subject.diagnostics},
			{"/traces/" + trace, subject.inspectTrace},
		} {
			endpoint := origin + v1.Prefix + route.path
			if route.path != "/capabilities" {
				endpoint += "?" + readScope
			}
			req, err := http.NewRequestWithContext(c.ctx, http.MethodGet, endpoint, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+subject.token)
			req.Header.Set("X-Management-Role", "Administrator")
			res, err := rawClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			allowedCode := http.StatusForbidden
			if route.allowed {
				allowedCode = http.StatusOK
			}
			if res.StatusCode == http.StatusOK && route.path == "/capabilities" {
				var allowed v1.Capabilities
				if err := json.NewDecoder(res.Body).Decode(&allowed); err != nil ||
					slices.Contains(allowed.Queries, v1.ClusterTopologyQuery) != subject.diagnostics {
					res.Body.Close()
					t.Fatalf("topology capability did not reflect %s diagnostics rights: %v", subject.name, err)
				}
			}
			if res.StatusCode == http.StatusOK && strings.HasPrefix(route.path, "/traces/") {
				var report v1.TraceReport
				if err := json.NewDecoder(res.Body).Decode(&report); err != nil || report.TraceID != trace || len(report.Spans) == 0 {
					res.Body.Close()
					t.Fatalf("allowed trace read lacked actual spans for %s: %v", subject.name, err)
				}
			}
			res.Body.Close()
			if res.StatusCode != allowedCode {
				t.Fatalf("%s %s received HTTP %d, expected %d", subject.name, route.path, res.StatusCode, allowedCode)
			}
		}
	}
	t.Log("all five independent bearer roles verified against real entity, diagnostics and Trace routes")
	store := geometryAuthorityStore(c)
	original, err := store.Get(c.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	initial := c.topology(c.west)
	plan := geometrySplitPlan(initial, "management-before-geometry-writes", -13)
	plan.Staged = true
	requestCtx, cancel := context.WithTimeout(c.ctx, 45*time.Second)
	defer cancel()
	pending := dispatchGeometryUntilPublication(c, requestCtx, c.west, plan, gate)
	progress, err := store.TopologyProgress(c.ctx)
	if err != nil || progress.ID != plan.ID || progress.Processed != 0 {
		t.Fatalf("expected a durable cancellable reservation: %+v %v", progress, err)
	}

	command := v1.ControlRequest{Action: v1.CancelTopologyAction, Change: plan.ID, Confirm: plan.ID}
	for _, tc := range []struct {
		token, instance, confirmation, origin string
		code                                  int
	}{
		{viewerToken, scope.InstanceID, plan.ID, "", http.StatusForbidden},
		{studioReadToken, scope.InstanceID, plan.ID, "", http.StatusForbidden},
		{testerToken, scope.InstanceID, plan.ID, "", http.StatusForbidden},
		{ungrantedAdminToken, scope.InstanceID, plan.ID, "", http.StatusForbidden},
		{operatorToken, "different-instance", plan.ID, "", http.StatusForbidden},
		{operatorToken, scope.InstanceID, "unconfirmed", "", http.StatusBadRequest},
		{operatorToken, scope.InstanceID, plan.ID, "https://unrelated.invalid", http.StatusForbidden},
	} {
		query := fmt.Sprintf("?world=%s&space=%s&instance=%s", scope.WorldID, scope.SpaceID, tc.instance)
		negative := command
		negative.Confirm = tc.confirmation
		body, err := json.Marshal(negative)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(c.ctx, http.MethodPost, origin+v1.ControlPath+query, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tc.token)
		req.Header.Set("Content-Type", "application/json")
		if tc.origin != "" {
			req.Header.Set("Origin", tc.origin)
		}
		req.Header.Set("X-Management-Role", "Administrator")
		resp, err := rawClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.code {
			t.Fatalf("control negative check returned %d, wanted %d", resp.StatusCode, tc.code)
		}
	}
	if os.Getenv("WF_STUDIO_PRODUCTION_CONTROL") == "1" {
		runStudioControlBrowser(c, studioControlBrowser{
			origin: origin, cert: cert, key: key, ca: ca, clientCert: clientCert, clientKey: clientKey,
			controlTokenFile: token, readTokenFile: studioRead, changeID: plan.ID,
		})
	}
	cli := exec.CommandContext(c.ctx, cliPath, "admin", v1.CancelTopologyAction, "-runtime", origin, "-token-file", token,
		"-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
		"-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID,
		"-change-id", plan.ID, "-confirm-change-id", plan.ID)
	payload, err := cli.CombinedOutput()
	if err != nil {
		t.Fatalf("wfctl cancel failed: %v %s", err, payload)
	}
	var receipt v1.ControlReceipt
	if err := json.Unmarshal(payload, &receipt); err != nil || receipt.ControlScope != scope ||
		receipt.Change != plan.ID || receipt.Action != command.Action || receipt.Outcome != "canceled" {
		t.Fatalf("invalid control receipt: %+v %v", receipt, err)
	}
	admin, closeAdmin, err := (managementhttp.ClientSettings{
		Origin: origin, TokenFile: adminFile, CAFile: ca, CertFile: clientCert, KeyFile: clientKey,
	}).Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer closeAdmin()
	if repeat, err := admin.Control(c.ctx, scope, command); err != nil || repeat != receipt {
		t.Fatalf("granted Administrator did not obtain the same durable cancellation: %+v %v", repeat, err)
	}
	gate.allow()
	if result := <-pending; !httpStatus(result.err, http.StatusConflict) && !httpStatus(result.err, http.StatusServiceUnavailable) {
		t.Fatalf("interrupted plan unexpectedly succeeded: %+v %v", result.value, result.err)
	}
	if err := c.adminCall(c.ctx, c.east, "/v3/topology", plan, nil); !httpStatus(err, http.StatusConflict) ||
		!strings.Contains(err.Error(), "topology_change_canceled") {
		t.Fatalf("re-submitting the canceled plan was not fenced by its persistent receipt: %v", err)
	}
	if repeat, err := read.Control(c.ctx, scope, command); err != nil || repeat != receipt {
		t.Fatalf("repeat changed the persistent receipt: %+v %v", repeat, err)
	}
	if _, err := store.TopologyProgress(c.ctx); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("canceled reservation remained active: %v", err)
	}
	current := c.topology(c.east)
	if !reflect.DeepEqual(current, initial) {
		t.Fatalf("cancellation changed published topology: %+v", current)
	}
	after, err := store.Get(c.ctx, id)
	if err != nil || after.Authority != original.Authority || after.Fencing != original.Fencing ||
		after.State.Version != original.State.Version || after.State.Position != original.State.Position {
		t.Fatalf("cancellation changed canonical authority or state: %+v %v", after, err)
	}
	waitFor(t, c.ctx, "protected operation audit", func(context.Context) error {
		log, err := os.ReadFile(filepath.Join(c.work, "management-geometry-west.log"))
		if err != nil {
			return err
		}
		for _, secret := range []string{operatorToken, viewerToken, studioReadToken, testerToken, adminToken, ungrantedAdminToken} {
			if bytes.Contains(log, []byte(secret)) {
				t.Fatal("control audit logged a credential")
			}
		}
		for _, decision := range []string{
			"operation=cancel-topology principal=operator world=" + string(scope.WorldID) + " instance=" + scope.InstanceID + " status=200",
			"operation=cancel-topology principal=viewer world=\"\" instance=\"\" status=403",
			"operation=cancel-topology principal=tester world=\"\" instance=\"\" status=403",
			"operation=cancel-topology principal=ungranted-admin world=\"\" instance=\"\" status=403",
			"operation=cancel-topology principal=administrator world=" + string(scope.WorldID) + " instance=" + scope.InstanceID + " status=200",
		} {
			if !bytes.Contains(log, []byte(decision)) {
				return errors.New("waiting for audit decision: " + decision)
			}
		}
		return nil
	})

	west.stop()
	west = startControlWorker("read-only-geometry-west", false)
	readOnly, err := read.Capabilities(c.ctx)
	if err != nil || readOnly.InstanceID == scope.InstanceID || len(readOnly.Control) != 0 {
		t.Fatalf("default production listener advertised control: %+v %v", readOnly, err)
	}
	if _, err := read.Control(c.ctx, v1.ControlScope{WorldID: scope.WorldID, SpaceID: scope.SpaceID, InstanceID: readOnly.InstanceID},
		command); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("default production listener enabled control: %v", err)
	}
	west.stop()
	startControlWorker("restored-management-west", true)
	restored, err := read.Capabilities(c.ctx)
	if err != nil || restored.InstanceID == scope.InstanceID {
		t.Fatalf("control Worker did not restart: %+v %v", restored, err)
	}
	retryScope := v1.ControlScope{WorldID: scope.WorldID, SpaceID: scope.SpaceID, InstanceID: restored.InstanceID}
	if retry, err := read.Control(c.ctx, retryScope, command); err != nil ||
		retry.ControlScope != retryScope || retry.Change != receipt.Change || retry.Outcome != receipt.Outcome {
		t.Fatalf("restart lost authoritative cancellation: %+v %v", retry, err)
	}
	t.Logf("control outcome=%s, durable retry identical, topology=%d and authority epoch=%d preserved", receipt.Outcome,
		current.Version, after.Authority.Epoch)
}

type studioControlBrowser struct {
	origin, cert, key, ca, clientCert, clientKey, controlTokenFile, readTokenFile, changeID string
}

func runStudioControlBrowser(c *authorityCluster, options studioControlBrowser) {
	c.t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		c.t.Fatal(err)
	}
	certificate, err := tls.LoadX509KeyPair(options.clientCert, options.clientKey)
	if err != nil {
		c.t.Fatal(err)
	}
	digest := sha256.Sum256(certificate.Certificate[0])
	auditPath := filepath.Join(c.work, "studio-operation-audit.json")
	config := studio.ProductionConfig{
		CertFile: options.cert, KeyFile: options.key, ClientCA: options.ca,
		Connections: []studio.ProductionConnection{{
			ID: "mesh", Label: "Durable Mesh", ControlTokenFile: options.controlTokenFile, AuditFile: auditPath,
			ClientSettings: managementhttp.ClientSettings{Origin: options.origin, CAFile: options.ca,
				CertFile: options.clientCert, KeyFile: options.clientKey, TokenFile: options.readTokenFile},
		}},
		Principals: []studio.ProductionPrincipal{{
			ID: "browser-operator", Role: "Operator", CertificateSHA256: hex.EncodeToString(digest[:]),
			Connections: []string{"mesh"}, ControlConnections: []string{"mesh"},
		}},
	}
	raw, err := json.Marshal(config)
	if err != nil {
		c.t.Fatal(err)
	}
	configPath := filepath.Join(c.work, "studio-control.json")
	if err := os.WriteFile(configPath, raw, 0o600); err != nil {
		c.t.Fatal(err)
	}
	address := authorityAddresses(c.t, 1)[0]
	proxyOrigin := "https://" + address
	startStudio := func(name string) *serviceProcess {
		return startService(c.t, c.work, name, filepath.Join(root, "web/studio/.build/studiod"),
			"-listen", address, "-production-config", configPath, "-assets", filepath.Join(root, "web/studio/dist"))
	}
	currentStudio := startStudio("production-studio-control")
	transport := &http.Transport{TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: loadTestRoots(c.t, options.ca)}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	var caps v1.Capabilities
	waitForStudio := func() {
		waitFor(c.t, c.ctx, "Production Studio authentication", func(ctx context.Context) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxyOrigin+"/studio/v1/capabilities", nil)
			if err != nil {
				return err
			}
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if err := json.NewDecoder(resp.Body).Decode(&caps); err != nil {
				return err
			}
			if resp.StatusCode != http.StatusOK || !slices.Contains(caps.Control, v1.CancelTopologyAction) {
				return fmt.Errorf("production Studio control is unavailable: %d", resp.StatusCode)
			}
			return nil
		})
	}
	waitForStudio()
	scope := url.Values{"connection": {"mesh"}, "world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)},
		"instance": {caps.InstanceID}}.Encode()
	if err := os.Mkdir(auditPath, 0o700); err != nil {
		c.t.Fatal(err)
	}
	command, err := json.Marshal(v1.ControlRequest{Action: v1.CancelTopologyAction, Change: options.changeID, Confirm: options.changeID})
	if err != nil {
		c.t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(c.ctx, http.MethodPost, proxyOrigin+"/studio/v1/admin/control?"+scope, bytes.NewReader(command))
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Origin", proxyOrigin)
	rejected, err := client.Do(request)
	if err != nil {
		c.t.Fatal(err)
	}
	rejected.Body.Close()
	if rejected.StatusCode != http.StatusServiceUnavailable {
		c.t.Fatalf("control request could proceed without its configured audit: %d", rejected.StatusCode)
	}
	if err := os.Remove(auditPath); err != nil {
		c.t.Fatal(err)
	}
	browser := exec.CommandContext(c.ctx, "npm", "--prefix", "web/studio", "run", "e2e")
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+proxyOrigin,
		"WF_STUDIO_CONTROL_CERT="+options.clientCert, "WF_STUDIO_CONTROL_KEY="+options.clientKey,
		"WF_STUDIO_CONTROL_CHANGE="+options.changeID)
	output, err := browser.CombinedOutput()
	if err != nil {
		c.t.Fatalf("Production Studio control browser: %v %s", err, output)
	}
	c.t.Logf("actual Studio browser against protected Runtime: %s", output)
	readAudit := func(ctx context.Context) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxyOrigin+"/studio/v1/admin/audit?"+scope, nil)
		if err != nil {
			return "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		var rows []struct {
			v1.ControlScope
			EventID       string
			EventOrigin   string
			EventClass    v1.EventClass
			Type          string
			Timestamp     time.Time
			At            time.Time
			SchemaVersion string
			Principal     string
			ChangeID      string
			Status        int
		}
		if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
			return "", err
		}
		if resp.StatusCode != http.StatusOK || len(rows) != 1 || rows[0].EventID == "" ||
			rows[0].EventOrigin != "management.audit" || rows[0].EventClass != v1.EventClassAudit ||
			rows[0].SchemaVersion != v1.Version || rows[0].Type != "management.control.operation" ||
			rows[0].Timestamp.IsZero() || !rows[0].Timestamp.Equal(rows[0].At) || rows[0].Principal != "browser-operator" ||
			rows[0].InstanceID != caps.InstanceID || rows[0].ChangeID != options.changeID || rows[0].Status != http.StatusOK {
			return "", fmt.Errorf("unexpected persisted audit result: HTTP %d %+v", resp.StatusCode, rows)
		}
		return rows[0].EventID, nil
	}
	first, err := readAudit(c.ctx)
	if err != nil {
		c.t.Fatal(err)
	}
	stored, err := os.ReadFile(auditPath)
	if err != nil {
		c.t.Fatal(err)
	}
	for _, path := range []string{options.controlTokenFile, options.readTokenFile} {
		secret, err := os.ReadFile(path)
		if err != nil {
			c.t.Fatal(err)
		}
		if bytes.Contains(stored, bytes.TrimSpace(secret)) {
			c.t.Fatal("operation audit persisted an upstream credential")
		}
	}
	currentStudio.stop()
	transport.CloseIdleConnections()
	startStudio("production-studio-audit-restarted")
	waitForStudio()
	restored, err := readAudit(c.ctx)
	if err != nil || restored != first {
		c.t.Fatalf("Studio restart lost the acknowledged audit event: %s %v", restored, err)
	}
	c.t.Logf("studio audit blocked an unrecordable operation and retained confirmed event %s across restart", restored)
}

func loadTestRoots(t *testing.T, path string) *x509.CertPool {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(payload) {
		t.Fatal("invalid local test CA")
	}
	return roots
}
