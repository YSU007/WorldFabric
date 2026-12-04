package studio

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/scenario/load"
	"distributed_world_engine/scenario/standard"
)

func TestLoadLabUsesIsolatedRuntimeAndEnforcesResourceLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	runner := standard.New(ctx)
	defer runner.Stop()
	service := httptest.NewServer(New(ctx, nil, runner, time.Second).Handler(http.NotFoundHandler()))
	defer service.Close()

	post := func(origin, config string) *http.Response {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, service.URL+Prefix+"/load/run", strings.NewReader(config))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Origin", origin)
		response, err := service.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		return response
	}
	for _, tc := range []struct {
		origin, body string
		status       int
	}{
		{"https://unrelated.invalid", "{}", http.StatusForbidden},
		{service.URL, `{"entities":1000000}`, http.StatusBadRequest},
		{service.URL, `{"consumers":5}`, http.StatusBadRequest},
		{service.URL, `{"durationMs":60000}`, http.StatusBadRequest},
	} {
		res := post(tc.origin, tc.body)
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Fatalf("load boundary admitted %s with %d", tc.body, res.StatusCode)
		}
	}

	config := load.DefaultConfig()
	config.DurationMS = 1000
	payload, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	res := post(service.URL, string(payload))
	defer res.Body.Close()
	var result loadResult
	if res.StatusCode != http.StatusOK || json.NewDecoder(res.Body).Decode(&result) != nil || result.Error != "" ||
		len(result.Report.Phases) != 5 || !strings.Contains(result.CSV, load.ManagementLive) ||
		!strings.Contains(result.CSV, load.StudioStream) || result.Report.Phases[4].StreamDeltas == 0 {
		t.Fatalf("Load Lab did not report a real isolated comparison: %+v", result)
	}
	if result.Run.ID == "" || result.Run.StartedAt.IsZero() {
		t.Fatalf("completed result omitted its execution identity: %+v", result.Run)
	}
	status, err := service.Client().Get(service.URL + Prefix + "/load/status")
	if err != nil {
		t.Fatal(err)
	}
	defer status.Body.Close()
	var latest loadStatus
	if status.StatusCode != http.StatusOK || json.NewDecoder(status.Body).Decode(&latest) != nil ||
		latest.Active != nil || len(latest.History) != 1 || latest.History[0].benchmarkIdentity != result.Run {
		t.Fatalf("the active and archived Runner identities disagree: %+v, result %+v", latest, result.Run)
	}
	saved, err := service.Client().Get(service.URL + Prefix + "/load/history/" + result.Run.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer saved.Body.Close()
	var archived loadResult
	if saved.StatusCode != http.StatusOK || json.NewDecoder(saved.Body).Decode(&archived) != nil || archived.Run != result.Run {
		t.Fatalf("the archived result did not preserve the execution identity: %+v", archived.Run)
	}
	if _, active := runner.Active(); active != nil {
		t.Fatal("load run replaced Playground World")
	}
	defaultHandler := New(ctx, nil, nil, time.Second).Handler(http.NotFoundHandler())
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1%s/load/run", Prefix), nil)
	request.Header.Set("Origin", "http://127.0.0.1")
	defaultHandler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNotImplemented {
		t.Fatalf("load runner exposed outside Sandbox: %d", recorder.Code)
	}
}

func TestLoadLabPublishesValidatedProgressAndReapsCancelledRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	runner := standard.New(ctx)
	defer runner.Stop()
	service := httptest.NewServer(New(ctx, nil, runner, time.Second).Handler(http.NotFoundHandler()))
	defer service.Close()

	read := func(path string, value any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, service.URL+Prefix+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := service.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(value) != nil {
			t.Fatalf("failed to read %s: %d", path, resp.StatusCode)
		}
	}
	wait := func(matches func(loadStatus) bool) loadStatus {
		t.Helper()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			var status loadStatus
			read("/load/status", &status)
			if matches(status) {
				return status
			}
			select {
			case <-ctx.Done():
				t.Fatalf("status predicate never held: %+v", status)
			case <-ticker.C:
			}
		}
	}
	start := func(requestCtx context.Context) *http.Request {
		t.Helper()
		req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, service.URL+Prefix+"/load/run",
			strings.NewReader(`{"durationMs":1000,"consumers":2}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Origin", service.URL)
		return req
	}

	runCtx, abort := context.WithCancel(ctx)
	defer abort()
	request := start(runCtx)
	ended := make(chan error, 1)
	go func() {
		resp, err := service.Client().Do(request)
		if resp != nil {
			resp.Body.Close()
		}
		ended <- err
	}()
	status := wait(func(value loadStatus) bool {
		return value.Active != nil && value.Active.Progress.Mode == load.ManagementLive &&
			value.Active.Progress.EngineTicks > 0 && value.Active.Progress.ViewSamples >= 2
	})
	activeID := status.Active.ID
	conflict, err := service.Client().Do(start(ctx))
	if err != nil {
		t.Fatal(err)
	}
	conflict.Body.Close()
	if conflict.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a concurrent run did not respect the shared slot: %d", conflict.StatusCode)
	}
	abort()
	if err := <-ended; err == nil {
		t.Fatal("the cancelled HTTP measurement completed")
	}
	status = wait(func(value loadStatus) bool { return value.Active == nil && len(value.History) == 1 })
	summary := status.History[0]
	if summary.ID != activeID || summary.State != "cancelled" || summary.FinishedAt == nil ||
		summary.FinishedAt.Before(summary.StartedAt) || summary.Config.Consumers != 2 {
		t.Fatalf("unexpected recorded cancellation: %+v", summary)
	}
	var archived loadResult
	read("/load/history/"+activeID, &archived)
	if len(archived.Report.Phases) != 2 || archived.Report.Phases[0].Mode != load.RuntimeOnly ||
		archived.Report.Phases[1].Mode != load.ManagementIdle || !strings.Contains(archived.Error, "context canceled") {
		t.Fatalf("history did not retain the two verified phases: %+v", archived)
	}
	if _, active := runner.Active(); active != nil {
		t.Fatal("benchmark changed the Playground")
	}

	retryCtx, abortRetry := context.WithCancel(ctx)
	defer abortRetry()
	retry := start(retryCtx)
	retried := make(chan error, 1)
	go func() {
		resp, err := service.Client().Do(retry)
		if resp != nil {
			resp.Body.Close()
		}
		retried <- err
	}()
	next := wait(func(value loadStatus) bool { return value.Active != nil && value.Active.ID != activeID })
	abortRetry()
	if err := <-retried; err == nil {
		t.Fatal("retry finished after its cancellation")
	}
	wait(func(value loadStatus) bool {
		return value.Active == nil && len(value.History) == 2 && value.History[0].ID == next.Active.ID
	})

	first, last := 1, maxLoadHistory+1
	archive := &loadArchive{}
	for i := first; i <= last; i++ {
		run := archive.begin(load.DefaultConfig(), (&load.Tracker{}).Current)
		archive.finish(run, loadResult{}, context.Canceled)
	}
	if len(archive.recent) != maxLoadHistory || archive.recent[0].ID != fmt.Sprint(last) ||
		archive.recent[maxLoadHistory-1].ID != fmt.Sprint(first+1) {
		t.Fatalf("history did not evict its oldest reports")
	}
}
