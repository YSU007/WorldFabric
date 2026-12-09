package studio

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

func TestLiveWorldRequiresSandboxOriginAndExplicitHighLoad(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	audit, err := OpenSandboxAudit(filepath.Join(t.TempDir(), "audit.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	dev := New(ctx, nil, nil, time.Second, WithChaosSandbox(sandbox.Binaries{}, audit))
	sandboxServer := New(ctx, nil, standard.New(ctx), time.Second, WithChaosSandbox(sandbox.Binaries{}, audit))
	production := New(ctx, nil, standard.New(ctx), time.Second, WithChaosSandbox(sandbox.Binaries{}, audit))
	production.productionConnection = "production"
	for _, item := range []struct {
		name, origin, body string
		server             *Server
		status             int
	}{
		{"development", "http://127.0.0.1", "{}", dev, http.StatusNotImplemented},
		{"production", "http://127.0.0.1", "{}", production, http.StatusNotImplemented},
		{"foreign origin", "http://unrelated.invalid", "{}", sandboxServer, http.StatusForbidden},
		{"missing origin", "", "{}", sandboxServer, http.StatusForbidden},
		{"missing high load confirmation", "http://127.0.0.1", `{"config":{"players":1000}}`, sandboxServer, http.StatusBadRequest},
		{"over budget", "http://127.0.0.1", `{"config":{"workers":99},"confirmHighLoad":true}`, sandboxServer, http.StatusBadRequest},
		{"unknown inputs", "http://127.0.0.1", `{"config":{"process":"untrusted"}}`, sandboxServer, http.StatusBadRequest},
	} {
		t.Run(item.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+liveWorldPath, strings.NewReader(item.body))
			if item.origin != "" {
				request.Header.Set("Origin", item.origin)
			}
			response := httptest.NewRecorder()
			item.server.Handler(http.NotFoundHandler()).ServeHTTP(response, request)
			if response.Code != item.status {
				t.Fatalf("got %d, want %d: %s", response.Code, item.status, response.Body.String())
			}
		})
	}
	for _, route := range []string{
		"/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/command",
		"/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/restart-worker",
		"/player-view?instance=unavailable&world=external&space=overworld&entity=1",
	} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+liveWorldPath+route, strings.NewReader("{}"))
		req.Header.Set("Origin", "http://unrelated.invalid")
		res := httptest.NewRecorder()
		sandboxServer.Handler(http.NotFoundHandler()).ServeHTTP(res, req)
		if res.Code != http.StatusForbidden {
			t.Fatalf("foreign origin accepted for %s: %d", route, res.Code)
		}
	}
	if len(audit.runs) != 0 || sandboxServer.liveWorld.run != nil {
		t.Fatal("rejected requests reserved a managed world")
	}
}

func TestLiveWorldRecordRemovalRequiresStoppedOwnedSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	audit, err := OpenSandboxAudit(filepath.Join(t.TempDir(), "audit.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	server := New(ctx, nil, standard.New(ctx), time.Second, WithChaosSandbox(sandbox.Binaries{}, audit))
	const id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	run := &liveWorldRun{
		done: make(chan struct{}),
		state: liveWorldState{
			ID:                id,
			LiveWorldProgress: sandbox.LiveWorldProgress{State: "running"},
		},
	}
	server.liveWorld.run = run
	handler := server.Handler(http.NotFoundHandler())
	remove := func(session, origin string) int {
		t.Helper()
		request := httptest.NewRequest(http.MethodDelete, "http://127.0.0.1"+liveWorldPath+"/"+session+"/record", nil)
		request.Header.Set("Origin", origin)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response.Code
	}
	const local = "http://127.0.0.1"
	if code := remove(id, "http://unrelated.invalid"); code != http.StatusForbidden {
		t.Fatalf("foreign origin got %d", code)
	}
	if code := remove("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", local); code != http.StatusNotFound {
		t.Fatalf("foreign session got %d", code)
	}
	if code := remove(id, local); code != http.StatusConflict {
		t.Fatalf("running session got %d", code)
	}
	run.state.State = "stopped"
	if code := remove(id, local); code != http.StatusConflict {
		t.Fatalf("session still releasing resources got %d", code)
	}
	close(run.done)
	if code := remove(id, local); code != http.StatusNoContent || server.liveWorld.run != nil {
		t.Fatalf("completed session got %d, remaining record %v", code, server.liveWorld.run)
	}
	if code := remove(id, local); code != http.StatusNotFound {
		t.Fatalf("removed session got %d", code)
	}
}
