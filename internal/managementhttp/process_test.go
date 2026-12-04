package managementhttp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
)

func TestProductionWorlddServesActualRuntimeThroughWfctl(t *testing.T) {
	if testing.Short() {
		t.Skip("starts the actual WorldFabric process over local mTLS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	work := t.TempDir()
	build := exec.CommandContext(ctx, "go", "build", "-o", work+string(os.PathSeparator), "./cmd/worldd", "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build WorldFabric processes: %v %s", err, output)
	}
	probe, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	probe.Close()

	const token = "test-production-viewer-0123456789abcdefgh"
	digest := sha256.Sum256([]byte(token))
	permissions, err := json.Marshal(accessConfig{Principals: []principalConfig{{
		ID: "example-reader", Role: viewer, TokenSHA256: hex.EncodeToString(digest[:]), Worlds: []foundation.WorldID{"example"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	write := func(name string, data []byte) string {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	policyFile := write("policy.json", permissions)
	tokenFile := write("token", []byte(token))
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)

	process := exec.CommandContext(ctx, filepath.Join(work, "worldd"), "-management-listen", address,
		"-management-mode", "production", "-management-access-file", policyFile,
		"-management-cert-file", cert, "-management-key-file", key, "-management-client-ca-file", ca)
	process.Stdout, process.Stderr = io.Discard, io.Discard
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		_ = process.Wait()
	}()

	origin := "https://" + address
	settings := ClientSettings{Origin: origin, TokenFile: tokenFile, CAFile: ca, CertFile: clientCert, KeyFile: clientKey}
	client, closeClient, err := settings.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer closeClient()
	for {
		probe, stop := context.WithTimeout(ctx, 400*time.Millisecond)
		caps, err := client.Capabilities(probe)
		stop()
		if err == nil && caps.WorldID == "example" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("production Management listener did not become ready: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	wfctl := exec.CommandContext(ctx, filepath.Join(work, "wfctl"), "entities", "inspect",
		"-runtime", origin, "-entity", "1", "-token-file", tokenFile, "-ca-file", ca,
		"-client-cert-file", clientCert, "-client-key-file", clientKey)
	wire, err := wfctl.CombinedOutput()
	if err != nil {
		t.Fatalf("wfctl did not authenticate: %v %s", err, wire)
	}
	var entity v1.Detail
	if err := json.Unmarshal(wire, &entity); err != nil || entity.ID != 1 || entity.Kind != "rover" {
		t.Fatalf("CLI did not inspect the actual managed World: %+v %v", entity, err)
	}
	if _, err := client.Diagnostics(ctx, "example", "overworld"); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer gained diagnostic privileges: %v", err)
	}
	transport := &http.Transport{TLSClientConfig: clientTLS}
	defer transport.CloseIdleConnections()
	direct := &http.Client{Transport: transport}
	for _, request := range []struct {
		path   string
		status int
		code   string
	}{{"/capabilities", http.StatusOK, ""}, {"/diagnostics?world=example&space=overworld", http.StatusForbidden, "permission_denied"}} {
		get, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+v1.Prefix+request.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		get.Header.Set("Authorization", "Bearer "+token)
		response, err := direct.Do(get)
		if err != nil {
			t.Fatal(err)
		}
		var report struct {
			APIVersion string
			Code       string
		}
		err = json.NewDecoder(response.Body).Decode(&report)
		response.Body.Close()
		if err != nil || response.StatusCode != request.status || response.Header.Get(v1.VersionHeader) != v1.Version ||
			report.Code != request.code || (request.status == http.StatusOK && report.APIVersion != v1.Version) {
			t.Fatalf("real endpoint version contract for %v: HTTP %d, headers %v, body %+v, error %v", request, response.StatusCode, response.Header, report, err)
		}
	}
}
