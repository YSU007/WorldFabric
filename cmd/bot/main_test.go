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
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.RoundsCompleted != 1 || report.Workload.Errors != 0 {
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
