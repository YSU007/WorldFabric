package sandbox

import (
	"context"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestManagedWorkerLinkAppliesDelayFailsAndRecovers(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("run make studio-chaos-test to provide the real isolated binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := t.TempDir()
	t.Setenv("TMPDIR", data)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	report := binaries.Run(ctx, LinkRecovery, nil)
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("managed Worker link assertions failed")
	}
	if report.Link == nil || report.Link.Delays == 0 || report.Link.Interruptions == 0 ||
		report.Link.ObservedDelayNS < report.Link.ConfiguredDelayNS || report.AfterEpoch != report.BeforeEpoch ||
		report.FailureTrace == nil || report.Evidence == nil || len(report.Evidence.Events) != 1 ||
		report.FailureTrace.TraceID != report.Evidence.Events[0].TraceID {
		t.Fatalf("missing command-link and trace evidence: %+v", report)
	}
	topology := checkTopologyPhases(t, report, "worker-command-link")
	for _, id := range []foundation.NodeID{"west", "east"} {
		node := findPhaseNode(t, topology[1], id)
		if node.Ready == nil || !*node.Ready {
			t.Fatalf("operating Worker was reported offline during a command-link fault: %+v", node)
		}
	}
	if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 {
		t.Fatalf("experiment left an isolated data directory: %+v %v", entries, err)
	}
}
