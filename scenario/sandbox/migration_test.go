package sandbox

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"
)

func TestManagedMigrationRecoversAfterTheSourceDiesBeforeReceivingReady(t *testing.T) {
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
	report := binaries.Run(ctx, MigrationFailure, nil)
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("managed handoff recovery assertions failed")
	}
	if report.MigrationID == "" || report.MigrationReadyAt == nil || report.StoppedAt == nil || report.RecoveredAt == nil ||
		report.StoppedAt.Before(*report.MigrationReadyAt) || report.RecoveredAt.Before(*report.StoppedAt) ||
		report.AfterEpoch != report.BeforeEpoch+1 || report.Survivor == nil || report.Survivor.ID != "east" ||
		report.Evidence == nil || len(report.Evidence.Events) < 2 || !slices.Contains(report.ObservedGaps, "generation_changed") {
		t.Fatalf("missing evidence of autonomous cross-Worker recovery: %+v", report)
	}
	topology := checkTopologyPhases(t, report, "handoff-commit")
	if findPhaseNode(t, topology[1], "west").Connection != "stopped" ||
		findPhaseNode(t, topology[2], "west").Connection != "connected" {
		t.Fatalf("migration recovery omitted the original Worker process transition: %+v", topology)
	}
	if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 {
		t.Fatalf("experiment left an isolated data directory: %+v %v", entries, err)
	}
}
