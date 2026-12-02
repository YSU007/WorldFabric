package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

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
	if report.Paced || report.RoundIntervalNS != 0 || report.RoundSchedule != nil || report.CadenceLagNS != nil {
		t.Fatalf("default local schedule was changed: %+v", report)
	}
	if strings.Contains(stdout.String(), `"guarded_input_http"`) {
		t.Fatal("default JSON included guarded input tracing")
	}
	stdout.Reset()
	if code := run(context.Background(), append(args, "--guarded-input-http-trace"), &stdout, &stderr); code != 2 || stdout.Len() != 0 {
		t.Fatalf("local trace flag exit %d", code)
	}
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
		report.MMOFirstRoundLatencyNS["input"] <= 0 || report.MMOFirstRoundLatencyNS["observe"] <= 0 ||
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

func TestBalancedCrossingFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	args := []string{"-entities", "8", "-movers", "4", "-observers", "2", "-samples", "1",
		"-cells", "2", "-distribution", "cross-all", "-balanced-crossing"}
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	var report workload.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || !report.BalancedCrossing ||
		report.RoundsCompleted != 1 || report.Workload.Errors != 0 {
		t.Fatalf("invalid balanced crossing report: %+v: %v", report, err)
	}
	for _, invalid := range [][]string{
		{"-balanced-crossing"},
		{"-balanced-crossing", "-distribution", "cross"},
		{"-balanced-crossing", "-scenario", "slg"},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := run(context.Background(), invalid, &stdout, &stderr); code != 2 ||
			stdout.Len() != 0 || !strings.Contains(stderr.String(), "balanced-crossing requires") {
			t.Fatalf("invalid %v: exit=%d out=%s err=%s", invalid, code, &stdout, &stderr)
		}
	}
}

func TestSLGChunkCoverageFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		enabled bool
		code    int
	}{
		{name: "default", args: []string{"-scenario", "slg"}},
		{name: "opt in", args: []string{"-scenario", "slg", "-slg-chunk-coverage"}, enabled: true},
		{name: "mmo rejected", args: []string{"-slg-chunk-coverage"}, code: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"-entities", "2", "-observers", "1", "-movers", "0", "-samples", "1", "-batch-aoi"}, tc.args...)
			var stdout, stderr bytes.Buffer
			if code := run(context.Background(), args, &stdout, &stderr); code != tc.code {
				t.Fatalf("exit %d, want %d: %s", code, tc.code, stderr.String())
			}
			if tc.code != 0 {
				if stdout.Len() != 0 || !strings.Contains(stderr.String(), "requires the slg scenario") {
					t.Fatalf("invalid combination: stdout=%s stderr=%s", stdout.String(), stderr.String())
				}
				return
			}
			var report workload.Report
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.SLGChunkCoverage != tc.enabled {
				t.Fatalf("reported coverage=%t, want %t: %v", report.SLGChunkCoverage, tc.enabled, err)
			}
		})
	}
}

func TestSLGRetainedObservationRequiresMeshAndBatch(t *testing.T) {
	for _, args := range [][]string{
		{"-scenario", "mmo", "-slg-retained-observation"},
		{"-scenario", "slg", "-slg-retained-observation", "-batch-aoi"},
		{"-scenario", "slg", "-slg-retained-observation", "-mesh", "unused.json"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), args, &stdout, &stderr); code != 2 || stdout.Len() != 0 ||
			!strings.Contains(stderr.String(), "slg-retained-observation requires the slg scenario, a mesh, and batch-aoi") {
			t.Fatalf("invalid combination %v: exit %d, stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
		}
	}
}

func TestWorkloadStartFileMatchesFormalWindow(t *testing.T) {
	startFile := filepath.Join(t.TempDir(), "formal-workload")
	args := []string{"-entities", "10", "-observers", "2", "-movers", "2", "-samples", "1",
		"-workload-start-file", startFile}
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	var report workload.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(startFile)
	if err != nil {
		t.Fatal(err)
	}
	started, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || started == 0 || started != report.WorkloadStartedUnixNS ||
		report.WorkloadEndedUnixNS <= started || report.Spawned != 10 || report.RoundsCompleted != 1 {
		t.Fatalf("invalid workload start evidence: value %d, report %+v, error %v", started, report, err)
	}

	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), args, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "signal workload start") {
		t.Fatalf("signal overwrite exit %d: %s", code, stderr.String())
	}
	again, err := os.ReadFile(startFile)
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatalf("signal overwrote an existing file: %q: %v", again, err)
	}
	var aborted workload.Report
	if err := json.Unmarshal(stdout.Bytes(), &aborted); err != nil || aborted.Spawned != 10 ||
		aborted.RoundsCompleted != 0 || aborted.WorkloadEndedUnixNS != 0 {
		t.Fatalf("signal failure ran the workload: %+v: %v", aborted, err)
	}
}

func TestRoundIntervalFlagKeepsTheWholeDurationWindow(t *testing.T) {
	const duration = 100 * time.Millisecond
	args := []string{"-entities", "2", "-observers", "1", "-movers", "1", "-tick-hz", "20",
		"-duration", duration.String(), "-round-interval", "1s"}
	var stdout, stderr bytes.Buffer
	wallStart := time.Now()
	if code := run(context.Background(), args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	var report workload.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if !report.Paced || report.TickIntervalNS != int64(50*time.Millisecond) || report.RoundIntervalNS != int64(time.Second) ||
		report.RoundsRequested != 1 || report.RoundsCompleted != 1 || report.RoundSchedule == nil ||
		*report.RoundSchedule != (workload.RoundSchedule{Started: 1}) ||
		report.Workload.ElapsedNS != int64(duration) || report.WorkloadEndedUnixNS-report.WorkloadStartedUnixNS != int64(duration) ||
		time.Since(wallStart) < duration || report.CadenceLagNS == nil || report.Workload.Operations["input"].Attempts != 1 {
		t.Fatalf("invalid fixed window: %+v", report)
	}
	for _, invalid := range []string{"nonsense", "-1ms", "0", "3601s"} {
		stdout.Reset()
		stderr.Reset()
		if code := run(context.Background(), []string{"-round-interval", invalid}, &stdout, &stderr); code != 2 ||
			stdout.Len() != 0 || !strings.Contains(stderr.String(), "round-interval") {
			t.Errorf("invalid interval %q: exit %d out=%s err=%s", invalid, code, &stdout, &stderr)
		}
	}
}
