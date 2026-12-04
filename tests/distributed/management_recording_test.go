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
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/recording"
)

func TestProductionManagementCapturesOnlyConfirmedDurableViewport(t *testing.T) {
	cluster := startAuthorityCluster(t, func(cfg *mesh.Config) { cfg.ReplicaSpatialIndex = true })
	cluster.westProcess.stop()
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	const operator, viewer = "disposable-recording-operator-token-0001", "disposable-recording-viewer-token-00001"
	scoped := func(id, role, token string, actions ...string) map[string]any {
		digest := sha256.Sum256([]byte(token))
		return map[string]any{"id": id, "role": role, "tokenSha256": hex.EncodeToString(digest[:]),
			"worlds": []foundation.WorldID{cluster.config.World}, "control": actions}
	}
	body, err := json.Marshal(map[string]any{"principals": []map[string]any{
		scoped("recording-operator", "Operator", operator, v1.RecordingCaptureAction),
		scoped("read-only", "Viewer", viewer),
	}})
	if err != nil {
		t.Fatal(err)
	}
	policy, token := filepath.Join(cluster.work, "managed-recording-access.json"), filepath.Join(cluster.work, "recording-operator.token")
	if err := os.WriteFile(policy, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token, []byte(operator), 0o600); err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	flags := []string{"-management-listen", address, "-management-mode", "production",
		"-management-access-file", policy, "-management-cert-file", cert, "-management-key-file", key,
		"-management-client-ca-file", ca, "-management-control"}
	start := func(name string, recordingEnabled bool) {
		args := slices.Clone(flags)
		if recordingEnabled {
			args = append(args, "-management-recording")
		}
		cluster.westProcess = cluster.startWorkerAtStore(name, "west", cluster.store, args...)
	}
	start("west-recording-control", true)
	transport := &http.Transport{TLSClientConfig: clientTLS}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport}
	read := func(path, credential string, out any) {
		t.Helper()
		req, err := http.NewRequestWithContext(cluster.ctx, http.MethodGet, origin+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+credential)
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(out) != nil {
			t.Fatalf("protected Management GET failed: %d", resp.StatusCode)
		}
	}
	var allowed, readOnly v1.Capabilities
	read(v1.Prefix+"/capabilities", operator, &allowed)
	read(v1.Prefix+"/capabilities", viewer, &readOnly)
	if !slices.Contains(allowed.Control, v1.RecordingCaptureAction) || slices.Contains(readOnly.Control, v1.RecordingCaptureAction) {
		t.Fatalf("capabilities did not respect the separate action grant: %v %v", allowed.Control, readOnly.Control)
	}
	entity := cluster.spawn(cluster.west, "capture-proof", -8)
	selection := v1.RecordingTarget{Worker: "west", Frames: 6, IntervalMillis: 250,
		Bounds: foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -2}, Max: foundation.Vec2{X: -6, Y: 2}}}
	command := v1.RecordingCaptureRequest{RecordingTarget: selection, RequestID: "approved-viewport", Confirm: selection}
	scope := url.Values{"world": {string(allowed.WorldID)}, "space": {string(cluster.config.Space)}, "instance": {allowed.InstanceID}}
	view := "/snapshot?" + scope.Encode() + "&worker=west&bounds=-10,-2,-6,2"
	waitFor(t, cluster.ctx, "actual Worker publishes recording subject", func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+v1.Prefix+view, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+operator)
		resp, err := httpClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("Worker projection status %d", resp.StatusCode)
		}
		var snapshot v1.Snapshot
		if err := json.NewDecoder(resp.Body).Decode(&snapshot); err != nil {
			return err
		}
		if !slices.ContainsFunc(snapshot.Entities, func(row v1.Entity) bool { return row.ID == entity.Entity }) ||
			snapshot.TopologyVersion != allowed.Spaces[0].TopologyVersion {
			return errors.New("Worker has not published the exact entity under the discovered topology")
		}
		return nil
	})
	post := func(ctx context.Context, scope url.Values, request v1.RecordingCaptureRequest, credential string) (*http.Response, error) {
		wire, err := json.Marshal(request)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+v1.RecordingCapturePath+"?"+scope.Encode(), bytes.NewReader(wire))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		return httpClient.Do(req)
	}
	expectStatus := func(scope url.Values, request v1.RecordingCaptureRequest, credential string, want int) {
		t.Helper()
		resp, err := post(cluster.ctx, scope, request, credential)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("protected record route status=%d, want %d", resp.StatusCode, want)
		}
	}
	expectStatus(scope, command, "", http.StatusUnauthorized)
	expectStatus(scope, command, viewer, http.StatusForbidden)
	for _, field := range []string{"world", "instance", "space"} {
		other, _ := url.ParseQuery(scope.Encode())
		other.Set(field, "unapproved")
		expectStatus(other, command, operator, http.StatusForbidden)
	}
	unconfirmed := command
	unconfirmed.Confirm.Frames--
	expectStatus(scope, unconfirmed, operator, http.StatusBadRequest)
	wrong := command
	wrong.Worker, wrong.Confirm.Worker = "east", "east"
	expectStatus(scope, wrong, operator, http.StatusNotImplemented)
	done := make(chan int, 2)
	enter := make(chan struct{})
	for range 2 {
		go func() {
			<-enter
			resp, err := post(cluster.ctx, scope, command, operator)
			if err != nil {
				done <- 0
				return
			}
			_ = resp.Body.Close()
			done <- resp.StatusCode
		}()
	}
	close(enter)
	statuses := []int{<-done, <-done}
	slices.Sort(statuses)
	if !slices.Equal(statuses, []int{http.StatusOK, http.StatusTooManyRequests}) {
		t.Fatalf("parallel captures bypassed the dedicated recording limit: %v", statuses)
	}
	binary := filepath.Join(cluster.work, "wfctl-recording")
	build := exec.CommandContext(cluster.ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, out)
	}
	archive, err := exec.CommandContext(cluster.ctx, binary, "recordings", "capture-managed",
		"-runtime", origin, "-world", string(allowed.WorldID), "-space", string(cluster.config.Space), "-instance", allowed.InstanceID,
		"-token-file", token, "-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
		"-worker", "west", "-bounds=-10,-2,-6,2", "-frames", "4", "-interval", "250ms", "-request-id", "recording-cli",
		"-confirm", "west/-10,-2,-6,2/4/250ms").CombinedOutput()
	summary, inspectErr := recording.Inspect(bytes.NewReader(archive))
	if err != nil || inspectErr != nil || summary.Integrity != "verified" || summary.InstanceID != allowed.InstanceID ||
		summary.Snapshots != 1 || summary.Deltas != 3 {
		t.Fatalf("independent CLI did not receive the actual scoped archive: %+v %v %v %s", summary, err, inspectErr, archive)
	}
	var envelope struct {
		Data string `json:"data"`
	}
	var timeline struct {
		Entries []struct {
			Frame v1.Frame `json:"frame"`
		} `json:"entries"`
	}
	if json.Unmarshal(archive, &envelope) != nil || json.Unmarshal([]byte(envelope.Data), &timeline) != nil ||
		len(timeline.Entries) == 0 || timeline.Entries[0].Frame.Snapshot == nil ||
		len(timeline.Entries[0].Frame.Snapshot.Entities) != 1 || timeline.Entries[0].Frame.Snapshot.Entities[0].ID != entity.Entity {
		t.Fatal("protected capture did not contain the actual Runtime entity")
	}
	logs, err := os.ReadFile(filepath.Join(cluster.work, "west-recording-control.log"))
	if err != nil || !strings.Contains(string(logs), "request_id_sha256=") ||
		!strings.Contains(string(logs), "operation=capture-observation principal=recording-operator") ||
		strings.Contains(string(logs), operator) || strings.Contains(string(logs), viewer) {
		t.Fatalf("protected capture was missing its redacted audit result: %v", err)
	}

	if os.Getenv("WF_STUDIO_MANAGED_RECORDING_BROWSER") == "1" {
		settings := managementhttp.ClientSettings{Origin: origin, CAFile: ca, CertFile: clientCert, KeyFile: clientKey}
		runProductionRecordingBrowser(cluster, settings, clientTLS, cert, key, token, viewer, allowed, entity.Entity)
	}

	cluster.westProcess.stop()
	start("west-recording-disabled", false)
	var disabled v1.Capabilities
	read(v1.Prefix+"/capabilities", operator, &disabled)
	if slices.Contains(disabled.Control, v1.RecordingCaptureAction) {
		t.Fatalf("recording advertised after starting with its default disabled setting: %+v", disabled)
	}
	expectStatus(scope, command, operator, http.StatusForbidden)
	scope.Set("instance", disabled.InstanceID)
	expectStatus(scope, command, operator, http.StatusNotImplemented)
}

func runProductionRecordingBrowser(c *authorityCluster, settings managementhttp.ClientSettings, operatorTLS *tls.Config,
	cert, key, operatorTokenFile, viewerToken string, caps v1.Capabilities, entityID foundation.EntityID,
) {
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
	write := func(name string, payload []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	fingerprint := func(config *tls.Config) string {
		digest := sha256.Sum256(config.Certificates[0].Certificate[0])
		return hex.EncodeToString(digest[:])
	}
	trust := write("recording-studio-ca.pem", append(read(settings.CAFile), read(otherCA)...))
	settings.TokenFile = write("recording-studio-read.token", []byte(viewerToken))
	auditPath := filepath.Join(c.work, "recording-studio-audit.json")
	production, err := studio.NewProduction(c.ctx, studio.ProductionConfig{CertFile: cert, KeyFile: key, ClientCA: trust,
		Connections: []studio.ProductionConnection{{ID: "recording", Label: "Persistent West",
			ClientSettings: settings, ControlTokenFile: operatorTokenFile, AuditFile: auditPath}},
		Principals: []studio.ProductionPrincipal{
			{ID: "browser-recording-operator", Role: "Operator", CertificateSHA256: fingerprint(operatorTLS),
				Connections: []string{"recording"}, RecordingConnections: []string{"recording"}},
			{ID: "other-browser", Role: "Operator", CertificateSHA256: fingerprint(otherTLS), Connections: []string{"recording"}},
		},
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer production.Close()
	server := httptest.NewUnstartedServer(production.Handler(http.FileServer(http.Dir(filepath.Join(root, "web/studio/dist")))))
	server.TLS = production.TLSConfig
	server.StartTLS()
	defer server.Close()
	browser := exec.CommandContext(c.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--",
		"--output="+filepath.Join(c.work, "recording-browser"), "--grep", "verifies a production observation archive")
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+server.URL, "WF_STUDIO_PRODUCTION_CONTROL=1",
		"WF_STUDIO_MANAGED_RECORDING_BROWSER=1", "WF_STUDIO_CONTROL_CERT="+settings.CertFile, "WF_STUDIO_CONTROL_KEY="+settings.KeyFile,
		"WF_STUDIO_RECORDING_OTHER_CERT="+otherCert, "WF_STUDIO_RECORDING_OTHER_KEY="+otherKey,
		fmt.Sprintf("WF_STUDIO_RECORDING_ENTITY=%d", entityID))
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("actual production recording in Chromium: %v %s", err, output)
	} else {
		t.Logf("actual production recording in Chromium: %s", output)
	}
	var persisted struct {
		Entries []struct {
			Instance string `json:"instanceId"`
			Action   string `json:"action"`
			Outcome  string `json:"outcome"`
			Front    string `json:"principal"`
		} `json:"entries"`
	}
	raw := read(auditPath)
	if err := json.Unmarshal(raw, &persisted); err != nil || len(persisted.Entries) != 1 ||
		persisted.Entries[0].Instance != caps.InstanceID || persisted.Entries[0].Action != v1.RecordingCaptureAction ||
		persisted.Entries[0].Outcome != "captured" || persisted.Entries[0].Front != "browser-recording-operator" ||
		bytes.Contains(raw, []byte(`"archive"`)) {
		t.Fatalf("Studio audit did not persist the scoped result metadata: %+v %v", persisted, err)
	}
}
