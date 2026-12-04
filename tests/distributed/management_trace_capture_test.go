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
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
)

func TestProductionManagementCapturesTracesOnlyInAuthorizedWorkerWindow(t *testing.T) {
	c := startAuthorityCluster(t)
	c.eastProcess.stop()
	cert, key, ca, clientCert, clientKey, browserTLS := testtls.Issue(t)
	tokens := make(map[string]string)
	var principals []map[string]any
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, principal := range []struct{ id, role, action string }{
		{"capture", "Operator", v1.TraceCaptureAction},
		{"other-control", "Operator", v1.CancelTopologyAction},
		{"read", "Developer", ""},
	} {
		token := []byte("worldfabric-isolated-test-trace-window-" + principal.id)
		digest := sha256.Sum256(token)
		row := map[string]any{"id": principal.id, "role": principal.role, "worlds": []string{string(c.config.World)},
			"tokenSha256": hex.EncodeToString(digest[:])}
		if principal.action != "" {
			row["control"] = []string{principal.action}
		}
		principals = append(principals, row)
		tokens[principal.id] = write(principal.id+".token", token)
	}
	policy, err := json.Marshal(map[string]any{"principals": principals})
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	c.startWorkerAtStore("east-trace-capture", "east", c.store, "-management-listen", address,
		"-management-mode", "production", "-management-control", "-management-trace-window",
		"-management-access-file", write("capture-management.json", policy), "-management-cert-file", cert,
		"-management-key-file", key, "-management-client-ca-file", ca)
	settings := managementhttp.ClientSettings{Origin: "https://" + address, CAFile: ca, CertFile: clientCert, KeyFile: clientKey}
	connect := func(name string) *v1.Client {
		t.Helper()
		config := settings
		config.TokenFile = tokens[name]
		client, closeClient, err := config.Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeClient)
		return client
	}
	controller, reader := connect("capture"), connect("read")
	caps, err := controller.Capabilities(c.ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.TraceCaptureAction}) || slices.Contains(caps.Queries, "trace-query") {
		t.Fatalf("wrong trace capture capability: %+v %v", caps, err)
	}
	readCaps, err := reader.Capabilities(c.ctx)
	if err != nil || !slices.Contains(readCaps.Queries, "trace-query") || len(readCaps.Control) != 0 {
		t.Fatalf("unexpected read-only trace capability: %+v %v", readCaps, err)
	}
	scope := v1.ControlScope{WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID, InstanceID: caps.InstanceID}

	entityID := c.spawn(c.east, "trace-window", 12).Entity
	writeAndObserve := func(commandID string) v1.Event {
		t.Helper()
		c.awaitCommand(c.east, haCommand(entityID, commandID, "public", commandID))
		var received v1.Event
		waitFor(t, c.ctx, "independent native command event "+commandID, func(ctx context.Context) error {
			page, err := reader.Events(ctx, v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID,
				Entity: entityID, CommandID: commandID, Type: runtimeevents.CommandCommitted})
			if err != nil {
				return err
			}
			if len(page.Events) != 1 {
				return fmt.Errorf("wanted one native receipt, got %d", len(page.Events))
			}
			received = page.Events[0]
			return nil
		})
		return received
	}
	if before := writeAndObserve("before-capture-window"); before.TraceID != "" {
		t.Fatalf("captured a trace without an authorized window: %+v", before)
	}
	target := v1.TraceCaptureTarget{Worker: "east", DurationSeconds: 5}
	cmd := v1.TraceCaptureRequest{RequestID: "scoped-window", TraceCaptureTarget: target, Confirm: target}
	for _, actor := range []*v1.Client{reader, connect("other-control")} {
		if _, err := actor.TraceCapture(c.ctx, scope, cmd); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("scope allowed a different principal: %v", err)
		}
	}
	badScope := scope
	badScope.InstanceID = "expired-worker"
	if _, err := controller.TraceCapture(c.ctx, badScope, cmd); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("scope allowed an old instance: %v", err)
	}
	wrong := cmd
	wrong.Worker = "west"
	wrong.Confirm = wrong.TraceCaptureTarget
	if _, err := controller.TraceCapture(c.ctx, scope, wrong); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("scope allowed the other Worker: %v", err)
	}

	var receipt v1.TraceCaptureReceipt
	if os.Getenv("WF_STUDIO_TRACE_CAPTURE_BROWSER") == "1" {
		receipt = runProductionTraceCaptureBrowser(c, settings, browserTLS, cert, key, tokens, scope)
		cmd.RequestID, cmd.TraceCaptureTarget, cmd.Confirm = receipt.RequestID, receipt.TraceCaptureTarget, receipt.TraceCaptureTarget
	} else {
		receipt = runTraceCaptureCLI(c, settings, tokens["capture"], scope, cmd)
	}
	if receipt.Outcome != "started" || receipt.ControlScope != scope || receipt.Worker != "east" ||
		receipt.EndsAt.Sub(receipt.StartedAt) != time.Duration(cmd.DurationSeconds)*time.Second {
		t.Fatalf("incorrect production trace capture receipt: %+v", receipt)
	}
	if duplicate, err := controller.TraceCapture(c.ctx, scope, cmd); err != nil || !sameTraceWindow(duplicate, receipt) {
		t.Fatalf("same capture did not replay its original interval: %+v %v", duplicate, err)
	}
	overlap := cmd
	overlap.RequestID = "overlapping-window"
	if _, err := controller.TraceCapture(c.ctx, scope, overlap); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("overlapping capture was admitted: %v", err)
	}
	conflicting := cmd
	conflicting.DurationSeconds++
	conflicting.Confirm = conflicting.TraceCaptureTarget
	if _, err := controller.TraceCapture(c.ctx, scope, conflicting); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("reused request ID opened a different interval: %v", err)
	}
	during := writeAndObserve("during-capture-window")
	if during.TraceID == "" || during.SpanID == "" || during.Timestamp.Before(receipt.StartedAt) || during.Timestamp.After(receipt.EndsAt) {
		t.Fatalf("missing scoped trace during the active window: %+v", during)
	}
	waitFor(t, c.ctx, "production capture deadline reaches its receipt end", func(_ context.Context) error {
		if time.Now().Before(receipt.EndsAt) {
			return errors.New("waiting for configured capture deadline")
		}
		return nil
	})
	if replay := runTraceCaptureCLI(c, settings, tokens["capture"], scope, cmd); !sameTraceWindow(replay, receipt) {
		t.Fatalf("wfctl retry extended the expired capture: %+v", replay)
	}
	if after := writeAndObserve("after-capture-window"); after.TraceID != "" {
		t.Fatalf("capture continued after its deadline: %+v", after)
	}
	trace, err := reader.Trace(c.ctx, v1.TraceQuery{World: scope.WorldID, Space: scope.SpaceID, TraceID: during.TraceID})
	if err != nil || !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.ID == during.SpanID && span.StartTimeNS >= receipt.StartedAt.UnixNano() && span.EndTimeNS <= receipt.EndsAt.UnixNano()
	}) {
		t.Fatalf("trace not retained within its acknowledged window: %+v %v", trace, err)
	}
}

func sameTraceWindow(a, b v1.TraceCaptureReceipt) bool {
	return a.ControlScope == b.ControlScope && a.TraceCaptureTarget == b.TraceCaptureTarget &&
		a.RequestID == b.RequestID && a.Outcome == b.Outcome && a.StartedAt.Equal(b.StartedAt) && a.EndsAt.Equal(b.EndsAt)
}

func runTraceCaptureCLI(c *authorityCluster, settings managementhttp.ClientSettings, token string,
	scope v1.ControlScope, cmd v1.TraceCaptureRequest,
) v1.TraceCaptureReceipt {
	c.t.Helper()
	command := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "admin", v1.TraceCaptureAction,
		"-runtime", settings.Origin, "-token-file", token, "-ca-file", settings.CAFile,
		"-client-cert-file", settings.CertFile, "-client-key-file", settings.KeyFile,
		"-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID,
		"-worker", string(cmd.Worker), "-duration-seconds", strconv.Itoa(cmd.DurationSeconds),
		"-confirm", fmt.Sprintf("%s/%d", cmd.Worker, cmd.DurationSeconds), "-request-id", cmd.RequestID)
	command.Dir = "../.."
	out, err := command.CombinedOutput()
	if err != nil {
		c.t.Fatalf("wfctl capture over mTLS: %v %s", err, out)
	}
	var receipt v1.TraceCaptureReceipt
	if err := json.Unmarshal(out, &receipt); err != nil {
		c.t.Fatalf("invalid machine-readable trace capture receipt: %v %s", err, out)
	}
	return receipt
}

func runProductionTraceCaptureBrowser(c *authorityCluster, settings managementhttp.ClientSettings, operatorTLS *tls.Config,
	cert, key string, tokens map[string]string, scope v1.ControlScope,
) v1.TraceCaptureReceipt {
	t := c.t
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	_, _, otherCA, otherCert, otherKey, otherTLS := testtls.Issue(t)
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	trust := filepath.Join(c.work, "studio-trace-clients-ca.pem")
	if err := os.WriteFile(trust, append(read(settings.CAFile), read(otherCA)...), 0o600); err != nil {
		t.Fatal(err)
	}
	fingerprint := func(config *tls.Config) string {
		id := sha256.Sum256(config.Certificates[0].Certificate[0])
		return hex.EncodeToString(id[:])
	}
	settings.TokenFile = tokens["read"]
	auditPath := filepath.Join(c.work, "trace-capture-audit.json")
	config := studio.ProductionConfig{CertFile: cert, KeyFile: key, ClientCA: trust,
		Connections: []studio.ProductionConnection{{ID: "tracing", Label: "Managed Worker",
			ClientSettings: settings, ControlTokenFile: tokens["capture"], AuditFile: auditPath}},
		Principals: []studio.ProductionPrincipal{
			{ID: "trace-browser", Role: "Operator", CertificateSHA256: fingerprint(operatorTLS),
				Connections: []string{"tracing"}, TraceCaptureConnections: []string{"tracing"}},
			{ID: "other-browser", Role: "Operator", CertificateSHA256: fingerprint(otherTLS), Connections: []string{"tracing"}},
		},
	}
	production, err := studio.NewProduction(c.ctx, config, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer production.Close()
	server := httptest.NewUnstartedServer(production.Handler(http.FileServer(http.Dir(filepath.Join(root, "web/studio/dist")))))
	server.TLS = production.TLSConfig
	server.StartTLS()
	defer server.Close()
	browser := exec.CommandContext(c.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--grep", "opens an authorized limited trace capture")
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+server.URL, "WF_STUDIO_PRODUCTION_CONTROL=1",
		"WF_STUDIO_TRACE_CAPTURE_BROWSER=1", "WF_STUDIO_CONTROL_CERT="+settings.CertFile, "WF_STUDIO_CONTROL_KEY="+settings.KeyFile,
		"WF_STUDIO_TRACE_OTHER_CERT="+otherCert, "WF_STUDIO_TRACE_OTHER_KEY="+otherKey)
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("real browser Trace capture: %v %s", err, output)
	} else {
		t.Logf("real browser Trace capture: %s", output)
	}

	query := url.Values{"connection": {"tracing"}, "world": {string(scope.WorldID)}, "space": {string(scope.SpaceID)}, "instance": {scope.InstanceID}}
	transport := &http.Transport{TLSClientConfig: operatorTLS}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	var rows []struct {
		Principal string                `json:"principal"`
		Action    string                `json:"action"`
		RequestID string                `json:"changeId"`
		Outcome   string                `json:"outcome"`
		Target    v1.TraceCaptureTarget `json:"traceCapture"`
		StartedAt time.Time             `json:"captureStartedAt"`
		EndsAt    time.Time             `json:"captureEndsAt"`
	}
	result, err := client.Get(server.URL + "/studio/v1/admin/audit?" + query.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	if result.StatusCode != http.StatusOK || json.NewDecoder(result.Body).Decode(&rows) != nil ||
		len(rows) != 1 || rows[0].Action != v1.TraceCaptureAction || rows[0].Principal != "trace-browser" {
		t.Fatalf("trace capture audit: HTTP %d %+v", result.StatusCode, rows)
	}
	received := rows[0]
	var saved struct {
		Entries json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal(read(auditPath), &saved); err != nil {
		t.Fatal(err)
	}
	persisted := rows[:0]
	if err := json.Unmarshal(saved.Entries, &persisted); err != nil || len(persisted) != 1 ||
		persisted[0].RequestID != received.RequestID || !persisted[0].StartedAt.Equal(received.StartedAt) ||
		!persisted[0].EndsAt.Equal(received.EndsAt) {
		t.Fatalf("durable Studio audit did not preserve the capture interval: %+v %v", persisted, err)
	}
	return v1.TraceCaptureReceipt{ControlScope: scope, TraceCaptureTarget: received.Target, RequestID: received.RequestID,
		Outcome: received.Outcome, StartedAt: received.StartedAt, EndsAt: received.EndsAt}
}
