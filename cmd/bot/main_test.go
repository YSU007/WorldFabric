package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"distributed_world_engine/internal/workload"
)

func TestRunProducesJSONAndExitCodes(t *testing.T) {
	var stdout, stderr bytes.Buffer
	args := []string{"-entities", "10", "-observers", "2", "-movers", "2", "-samples", "1"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	var report workload.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.RoundsCompleted != 1 || report.Workload.Errors != 0 || report.Parallelism != 1 {
		t.Fatalf("invalid JSON run: %+v %v", report, err)
	}
	stdout.Reset()
	if code := run(context.Background(), []string{"-scenario", "bad"}, &stdout, &stderr); code != 2 || stdout.Len() != 0 {
		t.Fatalf("invalid flag config exit %d", code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code := run(ctx, args, &stdout, &stderr); code != 1 {
		t.Fatalf("canceled workload exit %d", code)
	}
}

func TestParallelismFlagAndMetrics(t *testing.T) {
	var stdout, stderr bytes.Buffer
	args := []string{"-entities", "8", "-observers", "4", "-movers", "4", "-samples", "2", "-parallelism", "3"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	var report workload.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Parallelism != 3 || report.RoundsCompleted != 2 || report.Workload.Errors != 0 ||
		report.Workload.Operations["input"].Attempts != 8 || report.Workload.Operations["observe"].Attempts != 8 {
		t.Fatalf("unexpected parallel workload: %+v", report)
	}
	for _, path := range []string{"input", "observe"} {
		phase, found := report.MMOPhaseLatencyNS[path]
		if !found || phase.P99 < report.Workload.Operations[path].LatencyNS.P99 {
			t.Fatalf("%s phases: %+v", path, report.MMOPhaseLatencyNS)
		}
	}
	for _, invalid := range [][]string{
		{"-parallelism", "0"},
		{"-parallelism", "257"},
		{"-scenario", "slg", "-parallelism", "2"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := run(context.Background(), invalid, &stdout, &stderr); code != 2 || stdout.Len() > 0 || stderr.Len() == 0 {
			t.Fatalf("invalid arguments %v accepted: exit %d, stdout %s", invalid, code, stdout.String())
		}
	}
}
