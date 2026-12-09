package sandbox

import (
	"context"
	"os"
	"slices"
	"testing"

	"distributed_world_engine/scenario"
)

func TestManagedObserverHandoffPreservesRuntimeConfiguration(t *testing.T) {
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
	report := binaries.Run(context.Background(), ObserverHandoff, nil)
	if !report.Passed {
		t.Fatalf("real Observer handoff failed: %+v", report.Steps)
	}
	if report.MigrationID == "" || report.MigrationReadyAt == nil || report.AfterEpoch != report.BeforeEpoch+1 ||
		report.Evidence == nil || len(report.Evidence.Traces) != 1 || len(report.Evidence.Measurements) != 7 ||
		!slices.ContainsFunc(report.Steps, func(step scenario.StepResult) bool { return step.ID == "cleanup" && step.Passed }) {
		t.Fatalf("missing actual handoff and Observer evidence: %+v", report)
	}
	for _, expected := range []struct{ name, value string }{
		{"spatial.tiles.source.authority", "west"}, {"spatial.tiles.committed.authority", "east"},
	} {
		if !slices.ContainsFunc(report.Evidence.Measurements, func(measurement scenario.Measurement) bool {
			return measurement.Name == expected.name && measurement.Value == expected.value && measurement.Source == "worker.management"
		}) {
			t.Fatalf("missing committed tile evidence %v: %+v", expected, report.Evidence.Measurements)
		}
	}
	checkManagedProcessPairs(t, report, 5)
	if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 {
		t.Fatalf("Observer experiment left data or credentials: %+v %v", entries, err)
	}
}

func TestManagedObserverHandoffRequiresGatewayAndKeepsNoResourcesWithoutIt(t *testing.T) {
	binaries := Binaries{dir: t.TempDir()}
	if slices.Contains(binaries.Experiments(), ObserverHandoff) {
		t.Fatal("Observer scenario advertised without its required isolated Gateway binary")
	}
	report := binaries.Run(context.Background(), ObserverHandoff, nil)
	if report.Status != scenario.Blocked || len(report.ProcessEvents) != 0 {
		t.Fatalf("missing Gateway did not block before starting resources: %+v", report)
	}
}
