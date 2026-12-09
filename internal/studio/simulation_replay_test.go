package studio

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/recording"
	"distributed_world_engine/scenario/standard"
)

func TestSandboxReplayRunsTheRealFixedTickRuntime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runner := standard.New(ctx)
	defer runner.Stop()
	server := New(ctx, nil, runner, time.Second).Handler(http.NotFoundHandler())
	invoke := func(action string, body []byte, target any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+Prefix+"/replay/simulation/"+action, bytes.NewReader(body))
		req.Header.Set("Origin", "http://127.0.0.1")
		out := httptest.NewRecorder()
		server.ServeHTTP(out, req)
		if out.Code != http.StatusOK || json.NewDecoder(out.Body).Decode(target) != nil {
			t.Fatalf("%s failed: %d %s", action, out.Code, out.Body.String())
		}
	}
	var archive recording.SimulationArchive
	invoke("record", []byte(`{"seed":"1729"}`), &archive)
	if archive.Plan.Seed != 1729 || archive.ProfileVersion != "v1" || len(archive.Steps) < 2 {
		t.Fatalf("unexpected runtime archive: %+v", archive)
	}
	packet, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	var result recording.SimulationResult
	invoke("verify", packet, &result)
	if !result.Matched || result.ExecutedSteps != len(archive.Plan.Inputs) {
		t.Fatalf("simulation did not re-execute archived inputs: %+v", result)
	}
	archive.Plan.Inputs[2].Position.X++
	packet, err = json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	invoke("verify", packet, &result)
	if result.Matched || result.Divergence == nil || result.Divergence.Step != 3 {
		t.Fatalf("modified movement did not produce the first expected divergence: %+v", result)
	}
	inputs, err := json.Marshal(archive.Plan)
	if err != nil {
		t.Fatal(err)
	}
	var execution recording.InputExecutionResult
	invoke("execute", inputs, &execution)
	if execution.Mode != "input-reexecution" || execution.Runtime != "fixed-tick-local" ||
		execution.ExecutedSteps != len(archive.Plan.Inputs) || execution.FinalDigest == "" {
		t.Fatalf("did not complete isolated input execution: %+v", execution)
	}
}
