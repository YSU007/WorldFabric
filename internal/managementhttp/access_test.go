package managementhttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/testtls"
	"distributed_world_engine/internal/transporttls"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

// The audit logger may still be writing after the event stream returns to the client.
type auditLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *auditLogBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(data)
}

func (b *auditLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestProtectedManagementUsesTLSRolesScopesAndAudit(t *testing.T) {
	if err := (Settings{Mode: "production"}).ValidateListener("127.0.0.1:0"); err == nil {
		t.Fatal("production accepted a missing certificate or access policy")
	}
	if err := (Settings{}).ValidateListener("0.0.0.0:0"); err == nil {
		t.Fatal("default mode accepted a non-loopback listener")
	}

	ctx := context.Background()
	kernel, err := world.New(world.Config{ID: "protected-world", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "cell", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	if _, err := space.Spawn(ctx, entity.Spec{Kind: "actual-entity", Position: foundation.Vec2{X: 1, Y: 1}}); err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "kernel")
	if err != nil {
		t.Fatal(err)
	}

	const viewerToken = "test-viewer-token-0123456789abcdefgh"
	const developerToken = "test-developer-token-0123456789abcde"
	const otherWorldToken = "test-other-world-token-0123456789ab"
	digest := func(value string) string {
		sum := sha256.Sum256([]byte(value))
		return hex.EncodeToString(sum[:])
	}
	path := filepath.Join(t.TempDir(), "management-access.json")
	config, err := json.Marshal(accessConfig{Principals: []principalConfig{
		{ID: "viewer-test", Role: viewer, TokenSHA256: digest(viewerToken), Worlds: []foundation.WorldID{"protected-world"}},
		{ID: "developer-test", Role: developer, TokenSHA256: digest(developerToken), Worlds: []foundation.WorldID{"protected-world"}},
		{ID: "other-world-test", Role: administrator, TokenSHA256: digest(otherWorldToken), Worlds: []foundation.WorldID{"other-world"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, config, 0o600); err != nil {
		t.Fatal(err)
	}
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	var audit auditLogBuffer
	settings := Settings{
		Mode: "production", AccessFile: path, CertFile: cert, KeyFile: key, ClientCA: ca,
		Logger: slog.New(slog.NewJSONHandler(&audit, nil)),
	}
	server, listener, err := settings.Prepare("127.0.0.1:0", backend)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
		<-done
	})
	origin := "https://" + listener.Addr().String()
	certificateLess := clientTLS.Clone()
	certificateLess.Certificates = nil
	badTransport := &http.Transport{TLSClientConfig: certificateLess}
	defer badTransport.CloseIdleConnections()
	_, err = (&http.Client{Transport: badTransport, Timeout: time.Second}).Get(origin + v1.Prefix + "/capabilities")
	if err == nil {
		t.Fatal("mTLS protected Management accepted a client without a certificate")
	}
	transport := &http.Transport{TLSClientConfig: clientTLS}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second}

	for _, tc := range []struct {
		token, method, path, browserOrigin string
		status                             int
	}{
		{"", "GET", "/capabilities", "", http.StatusUnauthorized},
		{"invalid-token-value-do-not-record-this", "GET", "/capabilities", "", http.StatusUnauthorized},
		{viewerToken, "GET", "/capabilities", "", http.StatusOK},
		{viewerToken, "GET", "/entity/1?world=protected-world&space=space", "", http.StatusOK},
		{viewerToken, "GET", "/viewport?world=protected-world&space=space&bounds=0,0,8,8", "", http.StatusOK},
		{"", "GET", "/viewport?world=protected-world&space=space&bounds=0,0,8,8", "", http.StatusUnauthorized},
		{viewerToken, "GET", "/viewport?world=other-world&space=space&bounds=0,0,8,8", "", http.StatusForbidden},
		{viewerToken, "GET", "/viewport?world=protected-world&space=space&bounds=0,0,8,8&limit=1025", "", http.StatusBadRequest},
		{viewerToken, "GET", "/entity/1?world=protected-world&space=space&instance=unrelated", "", http.StatusForbidden},
		{viewerToken, "GET", "/entity/1?world=other-world&space=space", "", http.StatusForbidden},
		{viewerToken, "GET", "/diagnostics?world=protected-world&space=space", "", http.StatusForbidden},
		{developerToken, "GET", "/diagnostics?world=protected-world&space=space", origin, http.StatusOK},
		{developerToken, "GET", "/diagnostics?world=protected-world&space=space", "https://another.invalid", http.StatusForbidden},
		{developerToken, "POST", "/entity/1?world=protected-world&space=space", "", http.StatusForbidden},
		{otherWorldToken, "GET", "/capabilities", "", http.StatusForbidden},
	} {
		req, err := http.NewRequest(tc.method, origin+v1.Prefix+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		req.Header.Set("X-Management-Role", "Administrator")
		if tc.browserOrigin != "" {
			req.Header.Set("Origin", tc.browserOrigin)
		}
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || response.StatusCode != tc.status {
			t.Fatalf("%s %s returned %d, expected %d: %s %v", tc.method, tc.path, response.StatusCode, tc.status, body, err)
		}
		if tc.token == viewerToken && tc.path == "/capabilities" {
			var capabilities v1.Capabilities
			if err := json.Unmarshal(body, &capabilities); err != nil || capabilities.WorldID != kernel.ID() ||
				len(capabilities.Diagnostics) != 0 || len(capabilities.Control) != 0 ||
				len(capabilities.Permissions) != 1 || capabilities.Permissions[0] != "inspect" {
				t.Fatalf("authenticated capabilities exposed unavailable permissions: %+v %v", capabilities, err)
			}
		}
	}
	tokenFile := filepath.Join(t.TempDir(), "management-token")
	if err := os.WriteFile(tokenFile, []byte(viewerToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	settingsConnect := ClientSettings{Origin: origin, CAFile: ca, CertFile: clientCert, KeyFile: clientKey, TokenFile: tokenFile}
	read, finish, err := settingsConnect.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	actual, err := read.Entity(ctx, "protected-world", "space", 1)
	if err != nil || actual.Kind != "actual-entity" {
		t.Fatalf("authenticated Go client did not reach actual Runtime state: %+v %v", actual, err)
	}
	current, err := read.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bound := read.WithInstance(current.InstanceID)
	if _, err := bound.Entity(ctx, "protected-world", "space", 1); err != nil {
		t.Fatalf("instance-pinned query rejected the current instance: %v", err)
	}
	old := read.WithInstance("replaced-instance")
	if _, err := old.Entity(ctx, "protected-world", "space", 1); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("instance-pinned query reached a replacement instance: %v", err)
	}

	endWatch := errors.New("native event received")
	watchCtx, stopWatch := context.WithTimeout(ctx, time.Second)
	defer stopWatch()
	watchErr := bound.WatchEvents(watchCtx, v1.EventQuery{
		World: "protected-world", Space: "space", Type: "entity.created",
	}, func(page v1.EventPage) error {
		if len(page.Events) != 1 || page.Events[0].EventOrigin != v1.NativeRuntimeEvent {
			return errors.New("unexpected protected native event page")
		}
		return endWatch
	})
	if !errors.Is(watchErr, endWatch) {
		t.Fatalf("protected event stream could not return native Runtime data: %v", watchErr)
	}
	if output := audit.String(); !strings.Contains(output, `"principal":"developer-test"`) ||
		!strings.Contains(output, `"status":403`) || strings.Contains(output, viewerToken) || strings.Contains(output, developerToken) {
		t.Fatal("structured audit omitted decisions or included credentials")
	}
}

func TestRateLimitReleasesOnTheNextWindow(t *testing.T) {
	var bucket RequestLimiter
	now := time.Now()
	if !bucket.Allow(now, 1) || bucket.Allow(now, 1) || !bucket.Allow(now.Add(time.Second), 1) {
		t.Fatal("rate window did not constrain or resume traffic")
	}
}
