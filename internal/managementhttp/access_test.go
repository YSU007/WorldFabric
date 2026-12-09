package managementhttp

import (
	"bufio"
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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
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
		ChunkSize: 4, IndexSize: 2, SpatialTileDepth: 4, DebugObserverLimit: 1, TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	id, err := space.Spawn(ctx, entity.Spec{Kind: "actual-entity", Position: foundation.Vec2{X: 1, Y: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := space.Schedule(ctx, foundation.SimTime(time.Second), entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 2, Y: 2}}); err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "kernel")
	if err != nil {
		t.Fatal(err)
	}
	runtimeCaps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}

	const viewerToken = "test-viewer-token-0123456789abcdefgh"
	const developerToken = "test-developer-token-0123456789abcde"
	const otherWorldToken = "test-other-world-token-0123456789ab"
	const quotaToken = "test-tile-quota-token-0123456789abcd"
	const chunkToken = "test-chunk-reader-token-0123456789ab"
	digest := func(value string) string {
		sum := sha256.Sum256([]byte(value))
		return hex.EncodeToString(sum[:])
	}
	path := filepath.Join(t.TempDir(), "management-access.json")
	config, err := json.Marshal(accessConfig{Principals: []principalConfig{
		{ID: "viewer-test", Role: viewer, TokenSHA256: digest(viewerToken), Worlds: []foundation.WorldID{"protected-world"}},
		{ID: "developer-test", Role: developer, TokenSHA256: digest(developerToken), Worlds: []foundation.WorldID{"protected-world"}},
		{ID: "other-world-test", Role: administrator, TokenSHA256: digest(otherWorldToken), Worlds: []foundation.WorldID{"other-world"}},
		{ID: "tile-quota-test", Role: tester, TokenSHA256: digest(quotaToken), Worlds: []foundation.WorldID{"protected-world"}},
		{ID: "chunk-reader-test", Role: developer, TokenSHA256: digest(chunkToken), Worlds: []foundation.WorldID{"protected-world"}},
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
		{viewerToken, "GET", "/observers/debug?world=protected-world&space=space", "", http.StatusForbidden},
		{viewerToken, "GET", "/observers/debug?world=protected-world&space=space&density=true", "", http.StatusForbidden},
		{developerToken, "GET", "/observers/debug?world=protected-world&space=space&density=true", "", http.StatusOK},
		{developerToken, "GET", "/observers/debug?world=other-world&space=space&density=true", "", http.StatusForbidden},
		{developerToken, "GET", "/observers/debug?world=protected-world&space=space", "", http.StatusOK},
		{developerToken, "GET", "/observers/debug?world=other-world&space=space", "", http.StatusForbidden},
		{viewerToken, "GET", "/spatial/tiles?world=protected-world&space=space", "", http.StatusForbidden},
		{viewerToken, "GET", "/worlds/overview?world=protected-world", "", http.StatusForbidden},
		{viewerToken, "GET", "/spatial/chunks/0/0?world=protected-world&space=space", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/chunks/0/0?world=protected-world&space=space", "", http.StatusOK},
		{developerToken, "GET", "/spatial/chunks/0/0?world=other-world&space=space", "", http.StatusForbidden},
		{viewerToken, "GET", "/spatial/chunks?world=protected-world&space=space&x=0&y=0&width=1&height=1", "", http.StatusForbidden},
		{chunkToken, "GET", "/spatial/chunks?world=protected-world&space=space&x=0&y=0&width=1&height=1", "", http.StatusOK},
		{chunkToken, "GET", "/spatial/chunks?world=protected-world&space=space&x=0&y=0&width=9&height=8", "", http.StatusBadRequest},
		{developerToken, "GET", "/worlds/overview?world=protected-world", "", http.StatusOK},
		{developerToken, "GET", "/worlds/overview?world=other-world", "", http.StatusForbidden},
		{viewerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&group=cell", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles?world=other-world&space=space&view=committed&group=cell", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&group=cell", "", http.StatusNotImplemented},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&group=cell&level=1", "", http.StatusBadRequest},
		{viewerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&authority=east", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles?world=other-world&space=space&view=committed&authority=east", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&authority=east", "", http.StatusNotImplemented},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&authority=east", "", http.StatusBadRequest},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&authority=west&authority=east", "", http.StatusBadRequest},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&view=committed&authority=east&worker=east", "", http.StatusBadRequest},
		{viewerToken, "GET", "/spatial/tiles?world=protected-world&space=space&bounds=0,0,4,4&level=3&limit=4", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space&bounds=0,0,4,4&level=3&limit=4", "", http.StatusOK},
		{developerToken, "GET", "/spatial/tiles?world=other-world&space=space&bounds=0,0,4,4&level=3&limit=4", "", http.StatusForbidden},
		{viewerToken, "GET", "/spatial/tiles/watch?world=protected-world&space=space", "", http.StatusForbidden},
		{"", "GET", "/spatial/tiles/watch?world=protected-world&space=space", "", http.StatusUnauthorized},
		{developerToken, "GET", "/spatial/tiles/watch?world=other-world&space=space", "", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles/watch?world=protected-world&space=space", "https://another.invalid", http.StatusForbidden},
		{developerToken, "GET", "/spatial/tiles/watch?world=protected-world&space=space", origin, http.StatusOK},
		{developerToken, "GET", "/spatial/tiles?world=protected-world&space=space", "", http.StatusOK},
		{developerToken, "GET", "/spatial/tiles?world=other-world&space=space", "", http.StatusForbidden},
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
		var body []byte
		if tc.status == http.StatusOK && strings.HasPrefix(tc.path, "/spatial/tiles/watch?") {
			body, err = bufio.NewReader(response.Body).ReadBytes('\n')
			var frame v1.SpatialTileFrame
			if err == nil && (json.Unmarshal(body, &frame) != nil || frame.Type != "snapshot" || frame.Page.WorldID != kernel.ID()) {
				t.Fatalf("expected authenticated spatial snapshot, got %s", body)
			}
		} else {
			body, err = io.ReadAll(response.Body)
		}
		response.Body.Close()
		if err != nil || response.StatusCode != tc.status {
			t.Fatalf("%s %s returned %d, expected %d: %s %v", tc.method, tc.path, response.StatusCode, tc.status, body, err)
		}
		if tc.status == http.StatusOK && strings.Contains(tc.path, "/spatial/tiles?") && strings.Contains(tc.path, "&bounds=") {
			var page v1.SpatialRegionPage
			if err := json.Unmarshal(body, &page); err != nil || page.WorldID != kernel.ID() ||
				page.Offset != 0 || page.Next == nil || *page.Next != 4 || len(page.Tiles) != 4 {
				t.Fatalf("developer did not receive its bounded Management region: %+v %v", page, err)
			}
		}
		if tc.status == http.StatusOK && strings.HasPrefix(tc.path, "/spatial/chunks?") {
			var sample v1.ChunkPopulationPage
			if err := json.Unmarshal(body, &sample); err != nil || len(sample.Chunks) != 1 ||
				sample.Chunks[0].LogicalCount != 1 || sample.InstanceID != runtimeCaps.InstanceID {
				t.Fatalf("authorized Chunk sample differs from the real placement: %+v %v", sample, err)
			}
		}
		if tc.status == http.StatusOK && strings.HasPrefix(tc.path, "/worlds/overview?") {
			var sample v1.WorldOverview
			if err := json.Unmarshal(body, &sample); err != nil || len(sample.Spaces) != 1 ||
				sample.Spaces[0].PositionedTimers == nil || *sample.Spaces[0].PositionedTimers != 1 ||
				!sample.Matches(runtimeCaps.WorldID, runtimeCaps.InstanceID) {
				t.Fatalf("diagnostics did not receive the actual positioned timer: %+v %v", sample, err)
			}
		}
		if tc.token == viewerToken && tc.path == "/capabilities" {
			var capabilities v1.Capabilities
			if err := json.Unmarshal(body, &capabilities); err != nil || capabilities.WorldID != kernel.ID() ||
				len(capabilities.Diagnostics) != 0 || len(capabilities.Control) != 0 ||
				slices.Contains(capabilities.Queries, v1.SpatialTilesQuery) || slices.Contains(capabilities.Queries, v1.SpatialTileStreamQuery) ||
				slices.Contains(capabilities.Queries, v1.SpatialTileRegionQuery) || slices.Contains(capabilities.Queries, v1.ChunkPopulationQuery) ||
				len(capabilities.Spaces) != 1 || capabilities.Spaces[0].SpatialTileDepth != 0 || capabilities.Spaces[0].ChunkPopulation || capabilities.Spaces[0].DebugObservers ||
				slices.Contains(capabilities.Queries, v1.DebugObserversQuery) || slices.Contains(capabilities.Queries, v1.DebugObserverDensityQuery) || slices.Contains(capabilities.Queries, v1.PositionedTimerPopulationQuery) ||
				len(capabilities.Permissions) != 1 || capabilities.Permissions[0] != "inspect" {
				t.Fatalf("authenticated capabilities exposed unavailable permissions: %+v %v", capabilities, err)
			}
		}
	}

	// Protected stream slots cannot take up the principal's full inspection capacity.
	readAsTester := func(path string, want int) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, origin+v1.Prefix+path+"?world=protected-world&space=space", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+quotaToken)
		result, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = result.Body.Close() })
		if result.StatusCode != want {
			t.Fatalf("tester %s received %d; expected %d", path, result.StatusCode, want)
		}
		return result
	}
	firstStream := readAsTester("/spatial/tiles/watch", http.StatusOK)
	secondStream := readAsTester("/spatial/tiles/watch", http.StatusOK)
	_ = readAsTester("/spatial/tiles/watch", http.StatusTooManyRequests).Body.Close()
	_ = readAsTester("/spatial/tiles", http.StatusOK).Body.Close()
	_ = firstStream.Body.Close()
	_ = secondStream.Body.Close()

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

func TestDebugObserverControlRequiresExplicitMutualTLSGrant(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kernel, err := world.New(world.Config{ID: "managed-observer", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "cell", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 4, IndexSize: 2, DebugObserverLimit: 2, TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.NewWithDebugObserverControl(ctx, kernel, local.ProfileOptions{Name: "kernel"})
	if err != nil {
		t.Fatal(err)
	}
	const grantedToken = "fixture-operator-with-debug-observer-control"
	const deniedToken = "fixture-operator-without-debug-observer-control"
	const viewerToken = "fixture-viewer-without-debug-observer-read"
	var entries []principalConfig
	for i, token := range []string{deniedToken, grantedToken, viewerToken} {
		digest := sha256.Sum256([]byte(token))
		item := principalConfig{Role: operator, TokenSHA256: hex.EncodeToString(digest[:]), Worlds: []foundation.WorldID{kernel.ID()}}
		switch i {
		case 0:
			item.ID = "ungranted"
		case 1:
			item.ID, item.Control = "granted", []string{v1.DebugObserverControlAction}
		case 2:
			item.ID, item.Role = "viewer", viewer
		}
		entries = append(entries, item)
	}
	path := filepath.Join(t.TempDir(), "management-access.json")
	data, err := json.Marshal(accessConfig{Principals: entries})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	cert, key, ca, _, _, clientTLS := testtls.Issue(t)
	var audit auditLogBuffer
	settings := Settings{
		Mode: "production", AccessFile: path, CertFile: cert, KeyFile: key, ClientCA: ca,
		AllowControl: true, AllowDebugObservers: true, Logger: slog.New(slog.NewJSONHandler(&audit, nil)),
	}
	server, listener, err := settings.Prepare("127.0.0.1:0", backend)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
	t.Cleanup(func() { _ = server.Close(); <-done })
	target := "https://" + listener.Addr().String() + v1.DebugObserverControlPath + "?instance=" + backend.InstanceID() +
		"&world=" + string(kernel.ID()) + "&space=space"
	transport := &http.Transport{TLSClientConfig: clientTLS}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	command := []byte(`{"action":"create","requestId":"test","position":{"X":2,"Y":2},"configuration":{"shape":"circle","radius":2,"enabled":true,"maxEntities":4}}`)
	for _, item := range []struct {
		token string
		url   string
		want  int
	}{
		{deniedToken, target, http.StatusForbidden},
		{grantedToken, strings.Replace(target, "&space=space", "&space=another", 1), http.StatusForbidden},
		{grantedToken, target, http.StatusOK},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, item.url, bytes.NewReader(command))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+item.token)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != item.want {
			t.Fatalf("control status %d want %d: %s (%v)", res.StatusCode, item.want, body, err)
		}
	}
	second, err := http.NewRequestWithContext(ctx, http.MethodPost, target,
		strings.NewReader(strings.Replace(string(command), `"test"`, `"second"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	second.Header.Set("Content-Type", "application/json")
	second.Header.Set("Authorization", "Bearer "+grantedToken)
	created, err := client.Do(second)
	if err != nil {
		t.Fatal(err)
	}
	created.Body.Close()
	if created.StatusCode != http.StatusOK {
		t.Fatalf("create second observer: %s", created.Status)
	}
	compareURL := strings.Replace(target, v1.DebugObserverControlPath, v1.DebugObserversPath, 1) + "&compare=1&compare=2"
	for _, tc := range []struct {
		token, endpoint string
		status          int
	}{
		{viewerToken, compareURL, http.StatusForbidden},
		{deniedToken, compareURL, http.StatusOK},
		{grantedToken, strings.Replace(compareURL, "&space=space", "&space=another", 1), http.StatusForbidden},
		{grantedToken, compareURL + "&compare=2", http.StatusBadRequest},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, tc.endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tc.token)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tc.status {
			t.Fatalf("comparison got %d, want %d: %s (%v)", res.StatusCode, tc.status, body, err)
		}
		if tc.status == http.StatusOK {
			var result v1.DebugObserverResult
			if err := json.Unmarshal(body, &result); err != nil || result.Comparison == nil || len(result.Comparison.Rows) != 2 {
				t.Fatalf("authorized comparison: %s (%v)", body, err)
			}
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.Split(target, v1.DebugObserverControlPath)[0]+v1.Prefix+"/capabilities", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+viewerToken)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var caps v1.Capabilities
	err = json.NewDecoder(res.Body).Decode(&caps)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || slices.Contains(caps.Queries, v1.DebugObserverComparisonQuery) ||
		slices.Contains(caps.Queries, v1.DebugObserverEventQuery) {
		t.Fatalf("Viewer comparison capability: status %d, %v, %v", res.StatusCode, caps.Queries, err)
	}
	for _, route := range []string{"/events", "/events/watch"} {
		endpoint := strings.Replace(target, v1.DebugObserverControlPath, v1.Prefix+route, 1) + "&debugObserver=1"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+viewerToken)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusForbidden {
			t.Fatalf("Viewer native Debug Observer history %s: %s", route, res.Status)
		}
	}
	if log := audit.String(); !strings.Contains(log, `"observer_operation":"create"`) ||
		!strings.Contains(log, `"principal":"granted"`) || strings.Contains(log, grantedToken) {
		t.Fatalf("unexpected access audit %q", log)
	}
}

func TestProtectedManagementRestrictsPlannedMoverTiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kernel, err := world.New(world.Config{ID: "plans", Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "base", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, Mode: simulation.EventDriven, EventLimit: 32,
		SpatialTileDepth: 3, SpatialTilePlanMovers: true,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	id, err := space.Spawn(ctx, entity.Spec{Kind: "planned", Position: foundation.Vec2{X: 1, Y: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := space.Schedule(ctx, foundation.SimTime(time.Hour),
		entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 6, Y: 6}}); err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "planned-movers-test")
	if err != nil {
		t.Fatal(err)
	}
	const viewerKey = "planned-mover-viewer-test-0123456789"
	const developerKey = "planned-mover-developer-test-0123456789"
	const otherWorldKey = "planned-mover-other-world-test-0123456789"
	tokenHash := func(token string) string {
		digest := sha256.Sum256([]byte(token))
		return hex.EncodeToString(digest[:])
	}
	config, err := json.Marshal(accessConfig{Principals: []principalConfig{
		{ID: "viewer", Role: viewer, TokenSHA256: tokenHash(viewerKey), Worlds: []foundation.WorldID{"plans"}},
		{ID: "developer", Role: developer, TokenSHA256: tokenHash(developerKey), Worlds: []foundation.WorldID{"plans"}},
		{ID: "other-scope", Role: developer, TokenSHA256: tokenHash(otherWorldKey), Worlds: []foundation.WorldID{"elsewhere"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	accessPath := filepath.Join(t.TempDir(), "planned-movers-access.json")
	if err := os.WriteFile(accessPath, config, 0o600); err != nil {
		t.Fatal(err)
	}
	cert, key, ca, _, _, clientTLS := testtls.Issue(t)
	settings := Settings{Mode: "production", AccessFile: accessPath, CertFile: cert, KeyFile: key, ClientCA: ca}
	server, listener, err := settings.Prepare("127.0.0.1:0", backend)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
	t.Cleanup(func() { _ = server.Close(); <-done })
	transport := &http.Transport{TLSClientConfig: clientTLS}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	origin := "https://" + listener.Addr().String() + v1.Prefix
	get := func(path, token string, status int, destination any) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != status {
			t.Fatalf("unexpected HTTP status %d for %s", response.StatusCode, path)
		}
		if destination != nil {
			if err := json.NewDecoder(response.Body).Decode(destination); err != nil {
				t.Fatal(err)
			}
		}
	}
	var public, authorized v1.Capabilities
	get("/capabilities", viewerKey, http.StatusOK, &public)
	get("/capabilities", developerKey, http.StatusOK, &authorized)
	if len(public.Spaces) != 1 || public.Spaces[0].SpatialTilePlanMovers || slices.Contains(public.Queries, v1.SpatialTilePlanMoversQuery) ||
		len(authorized.Spaces) != 1 || !authorized.Spaces[0].SpatialTilePlanMovers || !slices.Contains(authorized.Queries, v1.SpatialTilePlanMoversQuery) {
		t.Fatalf("planned mover access is incorrectly advertised: Viewer=%+v Developer=%+v", public, authorized)
	}
	query := "/spatial/tiles?world=plans&space=map&population=" + v1.TileScheduledPositionMovers
	get(query, viewerKey, http.StatusForbidden, nil)
	get(query, otherWorldKey, http.StatusForbidden, nil)
	var page v1.SpatialTilePage
	get(query, developerKey, http.StatusOK, &page)
	if page.Population != v1.TileScheduledPositionMovers || page.LogicalCount != 1 {
		t.Fatalf("authorized aggregate does not describe the actual event queue: %+v", page)
	}
}
