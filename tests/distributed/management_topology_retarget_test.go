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
	"slices"
	"time"

	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
)

type topologyControlFixture struct {
	cluster                              *authorityCluster
	cert, key, ca, clientCert, clientKey string
	tls                                  *tls.Config
	origin                               string
	tokens                               map[string]string
	api                                  *v1.Client
	scope                                v1.ControlScope
}

func startTopologyControlManagement(c *authorityCluster, storeEndpoint string) *topologyControlFixture {
	t := c.t
	t.Helper()
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	f := &topologyControlFixture{cluster: c, cert: cert, key: key, ca: ca, clientCert: clientCert, clientKey: clientKey,
		tls: clientTLS, tokens: make(map[string]string)}
	var policy []map[string]any
	for _, principal := range []struct{ id, role, action string }{
		{"retarget", "Operator", v1.TopologyRetargetAction}, {"cancel", "Operator", v1.CancelTopologyAction},
		{"apply", "Operator", v1.TopologyApplyAction}, {"admit", "Operator", v1.NodeAdmissionAction},
		{"retire", "Operator", v1.NodeRetirementAction},
		{"read", "Developer", ""}, {"viewer", "Viewer", ""},
	} {
		token := "isolated-geometry-retarget-test-" + principal.id
		digest := sha256.Sum256([]byte(token))
		row := map[string]any{"id": principal.id, "role": principal.role, "tokenSha256": hex.EncodeToString(digest[:]),
			"worlds": []string{string(c.config.World)}}
		if principal.action != "" {
			row["control"] = []string{principal.action}
		}
		policy = append(policy, row)
		f.tokens[principal.id] = f.write(principal.id+".token", []byte(token))
	}
	raw, err := json.Marshal(map[string]any{"principals": policy})
	if err != nil {
		t.Fatal(err)
	}
	policyPath := f.write("retarget-policy.json", raw)
	address := authorityAddresses(t, 1)[0]
	f.origin = "https://" + address
	c.westProcess.stop()
	c.eastProcess.stop()
	startGeometryWorker(c, "retarget-primary-west", "west", c.west, storeEndpoint)
	startGeometryWorker(c, "retarget-primary-east", "east", c.east, storeEndpoint,
		"-management-mode", "production", "-management-listen", address, "-management-control",
		"-management-access-file", policyPath, "-management-cert-file", cert, "-management-key-file", key,
		"-management-client-ca-file", ca)
	reader, expected := "retarget", v1.TopologyRetargetAction
	if c.config.DurableStickyGeometry {
		reader, expected = "apply", v1.TopologyApplyAction
	}
	f.api = f.connect(reader)
	caps, err := f.api.Capabilities(c.ctx)
	if err != nil || !slices.Equal(caps.Control, []string{expected}) {
		t.Fatalf("incorrect scoped control discovery: %+v, %v", caps.Control, err)
	}
	f.scope = v1.ControlScope{WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID, InstanceID: caps.InstanceID}
	return f
}

func (f *topologyControlFixture) write(name string, contents []byte) string {
	t := f.cluster.t
	t.Helper()
	path := filepath.Join(f.cluster.work, name)
	if err := os.WriteFile(path, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (f *topologyControlFixture) clientSettings(token string) managementhttp.ClientSettings {
	return managementhttp.ClientSettings{Origin: f.origin, CAFile: f.ca, CertFile: f.clientCert,
		KeyFile: f.clientKey, TokenFile: f.tokens[token]}
}

func (f *topologyControlFixture) connect(token string) *v1.Client {
	t := f.cluster.t
	t.Helper()
	client, closeClient, err := f.clientSettings(token).Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeClient)
	return client
}

func (f *topologyControlFixture) cliRetarget(ctx context.Context, request v1.TopologyRetargetRequest) v1.TopologyRetargetReceipt {
	t := f.cluster.t
	t.Helper()
	binary := filepath.Join(f.cluster.work, "wfctl-retarget")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	command := exec.CommandContext(ctx, binary, "admin", v1.TopologyRetargetAction, "-runtime", f.origin,
		"-ca-file", f.ca, "-client-cert-file", f.clientCert, "-client-key-file", f.clientKey, "-token-file", f.tokens["retarget"],
		"-world", string(f.scope.WorldID), "-space", string(f.scope.SpaceID), "-instance", f.scope.InstanceID,
		"-change-id", request.ChangeID, "-confirm-change-id", request.Confirm.ChangeID,
		"-failed-worker", string(request.FailedWorker), "-confirm-failed-worker", string(request.Confirm.FailedWorker),
		"-replacement-worker", string(request.ReplacementWorker), "-confirm-replacement-worker", string(request.Confirm.ReplacementWorker))
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("wfctl topology replacement: %v %s", err, output)
	}
	var receipt v1.TopologyRetargetReceipt
	if err := json.Unmarshal(output, &receipt); err != nil || receipt.ControlScope != f.scope ||
		receipt.TopologyRetargetTarget != request.TopologyRetargetTarget || receipt.Outcome != "retargeted" {
		t.Fatalf("wrong wfctl receipt: %s, %v", output, err)
	}
	t.Logf("independent wfctl exact replacement receipt: %s", output)
	return receipt
}

func (f *topologyControlFixture) rejectsRetarget(ctx context.Context, command v1.TopologyRetargetRequest) {
	t := f.cluster.t
	t.Helper()
	for _, token := range []string{"cancel", "read", "viewer"} {
		if _, err := f.connect(token).TopologyRetarget(ctx, f.scope, command); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("%s was permitted to change topology: %v", token, err)
		}
	}
	wrongScope := f.scope
	wrongScope.InstanceID += "-stale"
	if _, err := f.api.TopologyRetarget(ctx, wrongScope, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("wrong instance should fail: %v", err)
	}
	wrongScope = f.scope
	wrongScope.WorldID += "-foreign"
	if _, err := f.api.TopologyRetarget(ctx, wrongScope, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("wrong world should fail: %v", err)
	}
	unconfirmed := command
	unconfirmed.Confirm.ReplacementWorker = "west"
	if _, err := f.api.TopologyRetarget(ctx, f.scope, unconfirmed); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("unconfirmed replacement underwent an operation: %v", err)
	}
}

func (f *topologyControlFixture) browserRetarget(ctx context.Context, command v1.TopologyRetargetRequest) {
	t := f.cluster.t
	t.Helper()
	f.browserTopology(ctx, v1.TopologyRetargetAction, "replaces a failed topology target", nil, func(rows []json.RawMessage) string {
		var entry struct {
			ID        string                    `json:"eventId"`
			Action    string                    `json:"action"`
			Principal string                    `json:"principal"`
			Outcome   string                    `json:"outcome"`
			Retarget  v1.TopologyRetargetTarget `json:"retarget"`
		}
		if len(rows) != 1 {
			t.Fatalf("unexpected audit count %d", len(rows))
		}
		if err := json.Unmarshal(rows[0], &entry); err != nil || entry.ID == "" ||
			entry.Action != v1.TopologyRetargetAction || entry.Principal != "retarget-operator" ||
			entry.Outcome != "retargeted" || entry.Retarget != command.TopologyRetargetTarget {
			t.Fatalf("missing scoped topology replacement audit: %+v %v", entry, err)
		}
		return entry.ID
	})
}

func (f *topologyControlFixture) browserTopology(ctx context.Context, action, grep string, extraEnv []string,
	checkAudit func([]json.RawMessage) string,
) {
	t := f.cluster.t
	t.Helper()
	_, _, restrictedCA, restrictedCert, restrictedKey, restrictedTLS := testtls.Issue(t)
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	fingerprint := func(client *tls.Config) string {
		key := sha256.Sum256(client.Certificates[0].Certificate[0])
		return hex.EncodeToString(key[:])
	}
	trust := f.write("studio-topology-ca.pem", append(read(f.ca), read(restrictedCA)...))
	operator := studio.ProductionPrincipal{ID: "retarget-operator", Role: "Operator", CertificateSHA256: fingerprint(f.tls),
		Connections: []string{"geometry"}, RetargetConnections: []string{"geometry"}}
	credential := "retarget"
	if action == v1.TopologyApplyAction {
		operator.ID, operator.RetargetConnections = "apply-operator", nil
		operator.TopologyApplyConnections = []string{"geometry"}
		credential = "apply"
	} else if action == v1.NodeAdmissionAction {
		operator.ID, operator.RetargetConnections = "admission-operator", nil
		operator.AdmissionConnections = []string{"geometry"}
		credential = "admit"
	} else if action == v1.NodeRetirementAction {
		operator.ID, operator.RetargetConnections = "retirement-operator", nil
		operator.RetirementConnections = []string{"geometry"}
		credential = "retire"
	}
	config := studio.ProductionConfig{CertFile: f.cert, KeyFile: f.key, ClientCA: trust,
		Connections: []studio.ProductionConnection{{
			ID: "geometry", Label: "Persistent topology", ControlTokenFile: f.tokens[credential],
			AuditFile: filepath.Join(f.cluster.work, "retarget-studio-audit.json"), ClientSettings: f.clientSettings("read"),
		}},
		Principals: []studio.ProductionPrincipal{
			operator,
			{ID: "cancel-only", Role: "Operator", CertificateSHA256: fingerprint(restrictedTLS),
				Connections: []string{"geometry"}, ControlConnections: []string{"geometry"}},
		}}
	encoded, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := f.write("retarget-studio.json", encoded)
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	start := func(name string) *serviceProcess {
		return startService(t, f.cluster.work, name, filepath.Join(root, "web/studio/.build/studiod"),
			"-listen", address, "-production-config", configPath, "-assets", filepath.Join(root, "web/studio/dist"))
	}
	process := start("retarget-studio")
	transport := &http.Transport{TLSClientConfig: f.tls}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	readJSON := func(ctx context.Context, path string, target any) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
		if err != nil {
			return err
		}
		reply, err := client.Do(req)
		if err != nil {
			return err
		}
		defer reply.Body.Close()
		if reply.StatusCode != http.StatusOK {
			return fmt.Errorf("Studio returned HTTP %d", reply.StatusCode)
		}
		return json.NewDecoder(reply.Body).Decode(target)
	}
	awaitStudio := func() {
		waitFor(t, f.cluster.ctx, "explicit Studio topology control permission", func(ctx context.Context) error {
			var caps v1.Capabilities
			if err := readJSON(ctx, "/studio/v1/capabilities?connection=geometry", &caps); err != nil {
				return err
			}
			if !slices.Equal(caps.Control, []string{action}) {
				return fmt.Errorf("Studio grants are incorrect: %+v", caps.Control)
			}
			return nil
		})
	}
	awaitStudio()
	browser := exec.CommandContext(ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--",
		"--output", filepath.Join(f.cluster.work, "browser-"+action), "--grep", grep)
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+origin, "WF_STUDIO_PRODUCTION_CONTROL=1",
		"WF_STUDIO_CONTROL_CERT="+f.clientCert, "WF_STUDIO_CONTROL_KEY="+f.clientKey,
		"WF_STUDIO_RETARGET_RESTRICTED_CERT="+restrictedCert, "WF_STUDIO_RETARGET_RESTRICTED_KEY="+restrictedKey)
	browser.Env = append(browser.Env, extraEnv...)
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("production topology control Chromium: %v %s", err, output)
	} else {
		t.Logf("production topology control Chromium: %s", output)
	}
	query := url.Values{"connection": {"geometry"}, "instance": {f.scope.InstanceID},
		"world": {string(f.scope.WorldID)}, "space": {string(f.scope.SpaceID)}}
	readAudit := func() string {
		t.Helper()
		var rows []json.RawMessage
		if err := readJSON(f.cluster.ctx, "/studio/v1/admin/audit?"+query.Encode(), &rows); err != nil {
			t.Fatal(err)
		}
		return checkAudit(rows)
	}
	id := readAudit()
	process.stop()
	start("topology-studio-restarted")
	awaitStudio()
	if next := readAudit(); next != id {
		t.Fatalf("audit changed after restarting Studio: %q != %q", next, id)
	}
}
