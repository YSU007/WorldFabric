package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"distributed_world_engine/recording"
)

func TestWfctlReplayRecordsExplicitInputsInRuntimeOrder(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	planPath := filepath.Join(dir, "plan.json")
	archivePath := filepath.Join(dir, "archive.json")
	plan := recording.PlanCrossing(1234)
	plan.Inputs[1].Value = "external input from a captured fixture"
	save := func(path string, value any) {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	save(planPath, plan)

	var out, diagnostics bytes.Buffer
	if code := run(ctx, []string{"replay", "record", "-plan", planPath}, &out, &diagnostics); code != 0 {
		t.Fatalf("record exit %d: %s", code, &diagnostics)
	}
	archive, err := recording.ReadSimulation(&out)
	if err != nil {
		t.Fatal(err)
	}
	if archive.Plan.Seed != plan.Seed || archive.Plan.Inputs[1].Value != plan.Inputs[1].Value {
		t.Fatalf("external inputs changed while recording: %+v", archive.Plan)
	}
	save(archivePath, archive)
	if code := run(ctx, []string{"replay", "verify", "-file", archivePath}, &out, &diagnostics); code != 0 {
		t.Fatalf("verify exit %d: %s", code, &diagnostics)
	}
	var result recording.SimulationResult
	if err := json.NewDecoder(&out).Decode(&result); err != nil || !result.Matched {
		t.Fatalf("expected real matching execution: %+v, %v", result, err)
	}
	verifiedDigest := result.FinalDigest
	archive.Plan.Inputs[1].Value = "changed recorded external input"
	save(archivePath, archive)
	out.Reset()
	if code := run(ctx, []string{"replay", "verify", "-file", archivePath}, &out, &diagnostics); code != 1 {
		t.Fatalf("expected divergence exit 1, got %d: %s", code, &diagnostics)
	}
	result = recording.SimulationResult{}
	if err := json.NewDecoder(&out).Decode(&result); err != nil || result.Matched ||
		result.Divergence == nil || result.Divergence.Step != 5 {
		t.Fatalf("expected the changed timer to diverge on execution: %+v, %v", result, err)
	}
	save(planPath, archive.Plan)
	out.Reset()
	if code := run(ctx, []string{"replay", "execute", "-plan", planPath}, &out, &diagnostics); code != 0 {
		t.Fatalf("input execution exit %d: %s", code, &diagnostics)
	}
	var execution recording.InputExecutionResult
	if err := json.Unmarshal(out.Bytes(), &execution); err != nil || execution.Mode != "input-reexecution" ||
		execution.ExecutedSteps != len(archive.Plan.Inputs) || execution.FinalDigest == verifiedDigest {
		t.Fatalf("expected new actual execution of the changed plan: %+v, %v", execution, err)
	}
	if bytes.Contains(out.Bytes(), []byte(`"matched"`)) {
		t.Fatal("input-only execution reported a deterministic comparison")
	}
	if code := run(ctx, []string{"replay", "record", "-plan", planPath, "-seed", "1"}, &out, &diagnostics); code != 2 {
		t.Fatalf("expected conflicting options to exit 2, got %d", code)
	}
}

func TestSimulationInputPlanRejectsUnknownAndUnboundedInputs(t *testing.T) {
	plans := []string{
		"null",
		`{"inputs":[{"kind":"tick","wallClock":"2026-12-04T13:30:00Z"}]}`,
		`{"scenarioId":"cross-cell-timers"} {}`,
		strings.Repeat(" ", recording.MaxSimulationArchive+1),
	}
	for _, plan := range plans {
		if _, err := recording.ReadSimulationPlan(strings.NewReader(plan)); err == nil {
			t.Fatalf("accepted an invalid replay input plan of %d bytes", len(plan))
		}
	}
}
