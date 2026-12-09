package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/testtls"
	"distributed_world_engine/internal/transporttls"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestWfctlReadsActualDebugObservers(t *testing.T) {
	ctx := context.Background()
	kernel, err := world.New(world.Config{ID: "diagnostic", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4, DebugObserverLimit: 2,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	member, err := space.Spawn(ctx, entity.Spec{Kind: "visible"})
	if err != nil {
		t.Fatal(err)
	}
	config := world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 4, MaxEntities: 16, Enabled: true}
	cursor, err := space.NewDebugObserver(ctx, world.ObserverAnchor{}, config, func(world.EntityInspection) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
	snapshot, err := cursor.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	command := func(args ...string) v1.DebugObserverResult {
		t.Helper()
		var out, stderr bytes.Buffer
		args = append(args, "-runtime", server.URL)
		if exit := run(ctx, args, &out, &stderr); exit != 0 {
			t.Fatalf("wfctl %v exited %d: %s", args, exit, stderr.String())
		}
		var decoded v1.DebugObserverResult
		if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
			t.Fatal(err)
		}
		return decoded
	}
	id := strconv.FormatUint(snapshot.ID, 10)
	if result := command("observers", "list"); !slices.Equal(result.IDs, []string{id}) {
		t.Fatalf("observer list %+v", result)
	}
	result := command("observers", "inspect", "-observer", id)
	if result.Observer == nil || result.Observer.Revision != snapshot.Revision ||
		!slices.Equal(result.Observer.Membership, []string{strconv.FormatUint(uint64(member), 10)}) {
		t.Fatalf("observer detail %+v", result)
	}
	second, err := space.NewDebugObserver(ctx, world.ObserverAnchor{}, config, func(world.EntityInspection) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	sample, err := second.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	secondID := strconv.FormatUint(sample.ID, 10)
	density := command("observers", "density").Density
	if density == nil || density.Total != 2 || density.Unassigned != 0 ||
		!slices.Equal(density.Cells, []v1.DebugObserverCellDensity{{Cell: "core", Count: 2}}) {
		t.Fatalf("observer density %+v", density)
	}
	comparison := command("observers", "compare", "-ids", id+","+secondID).Comparison
	if comparison == nil || len(comparison.Rows) != 2 || comparison.Rows[1].Observer.ID != sample.ID ||
		!slices.Equal(comparison.SharedMembers, []string{strconv.FormatUint(uint64(member), 10)}) {
		t.Fatalf("observer comparison %+v", comparison)
	}
	config.Radius = 8
	if _, err := second.Configure(ctx, sample.Revision, &config); err != nil {
		t.Fatal(err)
	}
	var eventOutput, eventError bytes.Buffer
	exit := run(ctx, []string{"events", "watch", "-runtime", server.URL, "-pages", "1", "-debug-observer", secondID}, &eventOutput, &eventError)
	if exit != 0 {
		t.Fatalf("wfctl event watch exited %d: %s", exit, eventError.String())
	}
	var page v1.EventPage
	if err := json.Unmarshal(eventOutput.Bytes(), &page); err != nil || len(page.Events) == 0 {
		t.Fatalf("wfctl observer history: %s (%v)", eventOutput.String(), err)
	}
	for _, event := range page.Events {
		if event.Payload.(map[string]any)["observerId"] != secondID {
			t.Fatalf("wfctl history mixed observers: %+v", page.Events)
		}
	}
	var out, stderr bytes.Buffer
	if exit := run(ctx, []string{"observers", "compare", "-ids", id + "," + id}, &out, &stderr); exit != 2 || out.Len() != 0 {
		t.Fatalf("invalid comparison returned %d, %s, %s", exit, out.String(), stderr.String())
	}
}

func TestWfctlControlsActualDebugObserverOverMutualTLS(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kernel, err := world.New(world.Config{ID: "cli-control", Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16}, Max: foundation.Vec2{X: 16, Y: 16}},
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second, EventLimit: 4, DebugObserverLimit: 1,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("map")
	if _, err := space.Spawn(ctx, entity.Spec{Kind: "visible"}); err != nil {
		t.Fatal(err)
	}
	backend, err := local.NewWithDebugObserverControl(ctx, kernel, local.ProfileOptions{Name: "kernel"})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const token = "observer-CLI-local-fixture-token-abcdef"
	hash := sha256.Sum256([]byte(token))
	access := write("access.json", []byte(`{"principals":[{"id":"fixture","role":"Operator","tokenSha256":"`+
		hex.EncodeToString(hash[:])+`","worlds":["cli-control"],"control":["debug-observer"]}]}`))
	tokenFile := write("token", []byte(token))
	cert, key, ca, clientCert, clientKey, _ := testtls.Issue(t)
	settings := managementhttp.Settings{Mode: "production", AccessFile: access, CertFile: cert, KeyFile: key, ClientCA: ca,
		AllowControl: true, AllowDebugObservers: true}
	server, listener, err := settings.Prepare("127.0.0.1:0", backend)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
	defer func() {
		_ = server.Close()
		if err := <-done; err != nil && err != http.ErrServerClosed {
			t.Error(err)
		}
	}()
	argsFor := func(action, input string) []string {
		t.Helper()
		return []string{"observers", action, "-request", write(action+".json", []byte(input)),
			"-runtime", "https://" + listener.Addr().String(), "-token-file", tokenFile,
			"-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
			"-instance", backend.InstanceID(), "-world", "cli-control", "-space", "map"}
	}
	call := func(action, input string) v1.DebugObserverReceipt {
		t.Helper()
		var out, stderr bytes.Buffer
		if exit := run(ctx, argsFor(action, input), &out, &stderr); exit != 0 {
			t.Fatalf("wfctl %s exited %d: %s", action, exit, stderr.String())
		}
		var result v1.DebugObserverReceipt
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	created := call("create", `{"action":"create","requestId":"from-cli","position":{"X":0,"Y":0},"configuration":{"shape":"circle","radius":2,"maxEntities":5,"enabled":true}}`)
	if created.Observer == nil || created.Observer.Revision != 1 || len(created.Observer.Membership) != 1 {
		t.Fatalf("unexpected create receipt %+v", created)
	}
	id := strconv.FormatUint(created.ID, 10)
	for _, invalid := range []struct {
		name, revision, configuration string
		exit                          int
		diagnostic                    string
	}{
		{"cadence", "1", `"shape":"circle","radius":2,"updateIntervalMs":1`, 2, "read the Observer command"},
		{"shape", "1", `"shape":"rectangle","width":4,"height":0`, 1, "invalid inspection query"},
		{"revision", "2", `"shape":"circle","radius":2`, 1, "conflict"},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			var out, stderr bytes.Buffer
			command := `{"action":"configure","id":"` + id + `","expectedRevision":"` + invalid.revision +
				`","configuration":{"maxEntities":5,"enabled":true,` + invalid.configuration + `}}`
			if code := run(ctx, argsFor("configure", command), &out, &stderr); code != invalid.exit ||
				out.Len() != 0 || !strings.Contains(stderr.String(), invalid.diagnostic) {
				t.Fatalf("configuration exit=%d output=%q diagnostic=%q", code, out.String(), stderr.String())
			}
			unchanged := call("resync", `{"action":"resync","id":"`+id+`"}`)
			if unchanged.Observer == nil || unchanged.Observer.Revision != 1 ||
				unchanged.Observer.Effective != created.Observer.Effective ||
				!slices.Equal(unchanged.Observer.Membership, created.Observer.Membership) {
				t.Fatalf("failed configuration changed the actual observer: %+v", unchanged)
			}
		})
	}
	up := call("configure", `{"action":"configure","id":"`+id+`","expectedRevision":"1","configuration":{"shape":"rectangle","width":4,"height":8,"maxEntities":5,"enabled":false}}`)
	if up.Observer == nil || up.Observer.Revision != 2 || up.Observer.Effective.Shape != "rectangle" || len(up.Left) != 1 {
		t.Fatalf("unexpected update receipt %+v", up)
	}
	renewed := call("resync", `{"action":"resync","id":"`+id+`"}`)
	if renewed.Observer == nil || renewed.Observer.Revision != 2 || len(renewed.Observer.Membership) != 0 {
		t.Fatalf("unexpected resync receipt %+v", renewed)
	}
	reset := call("reset", `{"action":"reset","id":"`+id+`","expectedRevision":"2"}`)
	if reset.Observer == nil || reset.Observer.Revision != 3 || reset.Observer.Effective.Shape != "circle" || len(reset.Entered) != 1 {
		t.Fatalf("unexpected reset receipt %+v", reset)
	}
	removed := call("remove", `{"action":"remove","id":"`+id+`","expectedRevision":"3"}`)
	if removed.ID != created.ID || len(space.DebugObserverIDs()) != 0 {
		t.Fatalf("unexpected close receipt %+v", removed)
	}
}
