package sandbox

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestManagedGatewayRecoversSameSessionThroughFreshConnection(t *testing.T) {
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
	report := binaries.Run(ctx, GatewayRecovery, nil)
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("Gateway recovery failed")
	}
	session := report.GatewaySession
	if session == nil || session.FaultHTTPStatus != 503 || session.BeforeSequence >= session.RecoveredSequence ||
		session.RecoveredSequence >= session.ReconnectedSequence || !session.TransportReopened || session.ReceiptsRetained != 2 ||
		session.ObserverReset == 0 ||
		report.Evidence == nil || len(report.Evidence.Events) != 2 || report.BeforeEpoch+1 != report.AfterEpoch {
		t.Fatalf("missing actual Gateway continuity or input receipt evidence: %+v %+v", report, session)
	}
	topology := checkTopologyPhases(t, report, "gateway-session")
	if findPhaseNode(t, topology[1], "west").Connection != "stopped" ||
		findPhaseNode(t, topology[1], "gateway").Connection != "responding" {
		t.Fatalf("the real Gateway did not remain reachable after Worker failure: %+v", topology[1])
	}
	checkManagedProcessPairs(t, report, 6)
	if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 {
		t.Fatalf("Gateway experiment did not clean up: %+v %v", entries, err)
	}
}

func TestGatewayExperimentRequiresInstalledManagedBinary(t *testing.T) {
	directory := t.TempDir()
	t.Setenv("TMPDIR", directory)
	binaries := Binaries{dir: directory}
	for _, id := range binaries.Experiments() {
		if id == GatewayRecovery {
			t.Fatal("experiment listed without its optional trusted binary")
		}
	}
	report := binaries.Run(context.Background(), GatewayRecovery, nil)
	if report.Status != "blocked" || len(report.ProcessEvents) != 0 {
		t.Fatalf("missing Gateway binary did not block before starting resources: %+v", report)
	}
	if _, err := os.Stat(filepath.Join(directory, "gateway-join")); !os.IsNotExist(err) {
		t.Fatalf("blocked experiment touched a Gateway credential: %v", err)
	}
}
