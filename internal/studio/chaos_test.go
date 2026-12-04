package studio

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

func TestChaosPermissionAndTargetBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	standardRunner := standard.New(ctx)
	defer standardRunner.Stop()
	for _, tc := range []struct {
		name    string
		server  *Server
		origin  string
		payload string
		status  int
	}{
		{"development", New(ctx, nil, nil, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://127.0.0.1",
			`{"id":"worker-crash-recovery","confirm":true}`, http.StatusNotImplemented},
		{"unconfigured", New(ctx, nil, standardRunner, time.Second), "http://127.0.0.1",
			`{"id":"worker-crash-recovery","confirm":true}`, http.StatusNotImplemented},
		{"cross-origin", New(ctx, nil, standardRunner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://unrelated.invalid",
			`{"id":"worker-crash-recovery","confirm":true}`, http.StatusForbidden},
		{"unconfirmed", New(ctx, nil, standardRunner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://127.0.0.1",
			`{"id":"worker-crash-recovery","confirm":false}`, http.StatusBadRequest},
		{"invalid-id", New(ctx, nil, standardRunner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://127.0.0.1",
			`{"id":"arbitrary","confirm":true}`, http.StatusBadRequest},
		{"unmanaged-target", New(ctx, nil, standardRunner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://127.0.0.1",
			`{"id":"worker-crash-recovery","confirm":true,"target":"another-worker"}`, http.StatusBadRequest},
		{"unmanaged-process", New(ctx, nil, standardRunner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://127.0.0.1",
			`{"id":"worker-crash-recovery","confirm":true,"pid":42}`, http.StatusBadRequest},
		{"unmanaged-arguments", New(ctx, nil, standardRunner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://127.0.0.1",
			`{"id":"worker-crash-recovery","confirm":true,"args":["extra"]}`, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+Prefix+"/chaos/run", strings.NewReader(tc.payload))
			req.Header.Set("Origin", tc.origin)
			res := httptest.NewRecorder()
			tc.server.Handler(http.NotFoundHandler()).ServeHTTP(res, req)
			if res.Code != tc.status {
				t.Fatalf("permission or target boundary returned %d: %s", res.Code, res.Body.String())
			}
			if tc.server.chaosRun.history != nil {
				t.Fatal("a denied request started a sandbox experiment")
			}
		})
	}
}

func TestChaosProcessStatusDoesNotOpenDevelopmentOrCrossOrigin(t *testing.T) {
	ctx := context.Background()
	runner := standard.New(ctx)
	defer runner.Stop()
	for _, test := range []struct {
		handler *Server
		origin  string
		status  int
	}{
		{New(ctx, nil, nil, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "", http.StatusNotImplemented},
		{New(ctx, nil, runner, time.Second), "", http.StatusNotImplemented},
		{New(ctx, nil, runner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "http://unrelated.invalid", http.StatusForbidden},
		{New(ctx, nil, runner, time.Second, WithChaosSandbox(sandbox.Binaries{}, nil)), "", http.StatusOK},
	} {
		request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1"+Prefix+"/chaos/status", nil)
		request.Header.Set("Origin", test.origin)
		recorder := httptest.NewRecorder()
		test.handler.Handler(http.NotFoundHandler()).ServeHTTP(recorder, request)
		if recorder.Code != test.status {
			t.Fatalf("unexpected process status availability: %d %s", recorder.Code, recorder.Body.String())
		}
		if recorder.Code == http.StatusOK && !strings.Contains(recorder.Body.String(), "idle") {
			t.Fatal("unstarted sandbox does not report idle")
		}
	}
}

func TestChaosAPIUsesRealSandbox(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("run make studio-chaos-test to provide the real isolated binaries")
	}
	bin, err := sandbox.OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	playground := standard.New(ctx)
	defer playground.Stop()
	path := t.TempDir() + "/chaos-audit.json"
	audit, err := OpenSandboxAudit(path)
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	service := httptest.NewServer(New(ctx, nil, playground, time.Second, WithChaosSandbox(bin, audit)).Handler(http.NotFoundHandler()))
	defer service.Close()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, service.URL+Prefix+"/chaos/run",
		strings.NewReader(`{"id":"worker-crash-recovery","confirm":true}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Origin", service.URL)
	response, err := service.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var report struct {
		sandbox.RecoveryReport
		AuditID       string
		AuditRecorded bool
	}
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&report) != nil ||
		report.AuditID == "" || !report.AuditRecorded || !report.Passed || report.BeforeEpoch == 0 || report.AfterEpoch != report.BeforeEpoch+1 ||
		report.DetectionNS == 0 || report.OutageNS <= report.DetectionNS {
		t.Fatalf("real fault experiment did not pass: %+v", report)
	}
	if _, active := playground.Active(); active != nil {
		t.Fatal("fault experiment affected the Playground")
	}
	cancelled, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	request, err = http.NewRequestWithContext(cancelled, http.MethodPost, service.URL+Prefix+"/chaos/run",
		strings.NewReader(`{"id":"worker-crash-recovery","confirm":true}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Origin", service.URL)
	done := make(chan error, 1)
	go func() {
		response, err := service.Client().Do(request)
		if response != nil {
			_ = response.Body.Close()
		}
		done <- err
	}()
	for {
		result, err := service.Client().Get(service.URL + Prefix + "/chaos/status")
		if err != nil {
			t.Fatal(err)
		}
		var state struct {
			State     string
			Processes []sandbox.ProcessEvent
		}
		err = json.NewDecoder(result.Body).Decode(&state)
		_ = result.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if state.State == "running" && len(state.Processes) > 0 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("second experiment ended before cancellation: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancelRun()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("client did not report request cancellation")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	service.Close()
	if err := audit.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSandboxAudit(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	afterRestart := httptest.NewServer(New(ctx, nil, playground, time.Second, WithChaosSandbox(bin, reopened)).Handler(http.NotFoundHandler()))
	defer afterRestart.Close()
	savedResponse, err := afterRestart.Client().Get(afterRestart.URL + Prefix + "/chaos/audit")
	if err != nil {
		t.Fatal(err)
	}
	defer savedResponse.Body.Close()
	var saved sandboxAuditDocument
	if err := json.NewDecoder(savedResponse.Body).Decode(&saved); err != nil || len(saved.Runs) != 2 {
		t.Fatalf("audit unavailable after Studio restart: %+v, %v", saved, err)
	}
	cancelEntry := saved.Runs[0]
	if cancelEntry.State != "cancelled" || cancelEntry.FinishedAt == nil || len(cancelEntry.Processes) < 2 {
		t.Fatalf("restart lost observed cancellation: %+v", cancelEntry)
	}
	children := map[int]bool{}
	for _, process := range cancelEntry.Processes {
		children[process.Ordinal] = process.State == "started"
	}
	for ordinal, running := range children {
		if running {
			t.Fatalf("cancelled experiment child %d has no recorded exit", ordinal)
		}
	}
	entry := saved.Runs[1]
	if entry.ID != report.AuditID || entry.State != "passed" || entry.InstanceID != report.InstanceID ||
		entry.FinishedAt == nil || len(entry.Processes) != 10 || len(entry.Processes) != len(report.ProcessEvents) {
		t.Fatalf("restart lost actual experiment outcome: %+v", entry)
	}
}
