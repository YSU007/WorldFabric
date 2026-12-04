package studio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/standard"
)

func TestSandboxStreamsRealSuiteAndKeepsScopedHistory(t *testing.T) {
	root, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	environment := standard.New(root)
	defer environment.Stop()
	server := httptest.NewServer(New(root, nil, environment, time.Second).Handler(http.NotFoundHandler()))
	defer server.Close()
	target := server.URL + Prefix
	start := func(origin, body string) *http.Response {
		request, err := http.NewRequestWithContext(root, http.MethodPost, target+"/verify/watch", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Origin", origin)
		res, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	res := start("http://unrelated.invalid", `{"suite":"local-regressions"}`)
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin suite unexpectedly available: %s", res.Status)
	}
	res = start(server.URL, `{"suite":"local-regressions"}`)
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("invalid stream response: %s", res.Status)
	}
	decoder := json.NewDecoder(res.Body)
	var message testUpdate
	if err := decoder.Decode(&message); err != nil || message.Type != "started" {
		t.Fatalf("missing start message: %+v %v", message, err)
	}
	steps := map[string]int{}
	finished := testRun{}
	for {
		message = testUpdate{}
		err := decoder.Decode(&message)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		switch message.Type {
		case "step":
			if finished.ID != "" || message.Step == nil || !message.Step.Passed {
				t.Fatalf("invalid step: %+v", message)
			}
			steps[message.Scenario]++
		case "finished":
			if message.Run == nil {
				t.Fatal("empty final report")
			}
			finished = *message.Run
		default:
			t.Fatalf("unexpected update: %s", message.Type)
		}
	}
	if finished.ID == "" || finished.Suite == nil || finished.Suite.Status != scenario.Passed ||
		len(steps) != 4 || len(finished.Suite.Reports) != 4 || steps["mmo-idempotent-command"] == 0 {
		t.Fatalf("invalid suite report: %+v, steps %+v", finished.Suite, steps)
	}
	instances := map[string]bool{}
	for _, report := range finished.Suite.Reports {
		if report.InstanceID == "" || instances[report.InstanceID] || len(report.Steps) != steps[report.Scenario] {
			t.Fatalf("suite did not isolate or report runtime case: %+v", report)
		}
		instances[report.InstanceID] = true
	}
	request, err := http.NewRequestWithContext(root, http.MethodGet, target+"/verify/history", nil)
	if err != nil {
		t.Fatal(err)
	}
	history, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer history.Body.Close()
	var runs []testRun
	if err := json.NewDecoder(history.Body).Decode(&runs); err != nil || len(runs) != 1 || runs[0].ID != finished.ID {
		t.Fatalf("finished run not available in history: %+v %v", runs, err)
	}

	development := New(root, nil, nil, time.Second).Handler(http.NotFoundHandler())
	recorder := httptest.NewRecorder()
	development.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://127.0.0.1"+Prefix+"/verify/history", nil))
	if recorder.Code != http.StatusNotImplemented {
		t.Fatalf("history exposed in development mode: %d", recorder.Code)
	}
}
