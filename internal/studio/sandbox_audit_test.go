package studio

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

func TestSandboxAuditRetainsBoundedHistoryAndUnknownOutcome(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.json")
	audit, err := OpenSandboxAudit(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = audit.Close() })
	if other, err := OpenSandboxAudit(path); err == nil {
		_ = other.Close()
		t.Fatal("second Studio acquired the same Sandbox audit")
	}
	var id string
	for range maxSandboxAuditRuns + 1 {
		var err error
		id, err = audit.begin(sandbox.WorkerRecovery, "test-lab")
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := audit.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSandboxAudit(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(reopened.runs) != maxSandboxAuditRuns || reopened.runs[0].ID != id {
		t.Fatal("incorrect bounded audit history")
	}
	for _, run := range reopened.runs {
		if run.State != "interrupted" || run.FinishedAt != nil {
			t.Fatalf("unfinished request claims a known outcome: %+v", run)
		}
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("audit file is not private: %v", err)
	}
}

func TestSandboxAuditFailurePreventsProcessLaunch(t *testing.T) {
	parent := t.TempDir()
	directory := filepath.Join(parent, "audit")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	audit, err := OpenSandboxAudit(filepath.Join(directory, "audit.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	// A disappeared directory prevents the next atomic append without
	// requiring OS-user-dependent permissions in the test.
	if err := os.Rename(directory, filepath.Join(parent, "unavailable")); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	runner := standard.New(ctx)
	defer runner.Stop()
	service := httptest.NewServer(New(ctx, nil, runner, time.Second, WithChaosSandbox(sandbox.Binaries{}, audit)).Handler(http.NotFoundHandler()))
	defer service.Close()
	for path, payload := range map[string]string{
		"/chaos/run":    `{"id":"worker-crash-recovery","confirm":true}`,
		"/verify/watch": `{"experiment":"worker-crash-recovery","confirm":true}`,
	} {
		request, err := http.NewRequest(http.MethodPost, service.URL+Prefix+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Origin", service.URL)
		response, err := service.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("%s accepted an experiment without its audit: %d", path, response.StatusCode)
		}
	}
	response, err := service.Client().Get(service.URL + Prefix + "/chaos/status")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var status struct {
		State string
	}
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil || status.State != "idle" {
		t.Fatalf("experiment monitor ran without an audit: %+v %v", status, err)
	}
}

func TestSandboxAuditRequiresLocalSandboxOrigin(t *testing.T) {
	audit, err := OpenSandboxAudit(filepath.Join(t.TempDir(), "audit.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	ctx := context.Background()
	runner := standard.New(ctx)
	defer runner.Stop()
	for _, test := range []struct {
		runner *standard.Runner
		origin string
		status int
	}{
		{nil, "", http.StatusNotImplemented},
		{runner, "http://unrelated.invalid", http.StatusForbidden},
		{runner, "http://127.0.0.1", http.StatusOK},
	} {
		request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1"+Prefix+"/chaos/audit", nil)
		request.Header.Set("Origin", test.origin)
		recorder := httptest.NewRecorder()
		New(ctx, nil, test.runner, time.Second, WithChaosSandbox(sandbox.Binaries{}, audit)).
			Handler(http.NotFoundHandler()).ServeHTTP(recorder, request)
		if recorder.Code != test.status {
			t.Fatalf("unexpected audit availability: %d %s", recorder.Code, recorder.Body.String())
		}
	}
}

func TestSandboxAuditReopensAfterLiveWorldStop(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.json")
	audit, err := OpenSandboxAudit(path)
	if err != nil {
		t.Fatal(err)
	}
	key, err := audit.begin(liveWorldExperiment, liveWorldEntryPoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := audit.finishRun(key, "stopped", "instance", nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := audit.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSandboxAudit(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(reopened.runs) != 1 || reopened.runs[0].ID != key || reopened.runs[0].State != "stopped" {
		t.Fatalf("unexpected Live World audit record: %+v", reopened.runs)
	}
}
