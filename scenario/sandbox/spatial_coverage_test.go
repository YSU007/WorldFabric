package sandbox

import (
	"context"
	"os"
	"slices"
	"testing"

	"distributed_world_engine/scenario"
)

func TestManagedFixedMeshVerifiesActualPartialCoverage(t *testing.T) {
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
	report := binaries.Run(context.Background(), FixedMeshCoverage, nil)
	if !report.Passed || report.Evidence == nil || !slices.ContainsFunc(report.Steps, func(step scenario.StepResult) bool {
		return step.ID == "cleanup" && step.Passed
	}) {
		t.Fatalf("missing actual coverage or cleanup: %+v", report)
	}
	for name, value := range map[string]string{
		"complete.coverage": "complete", "partial.coverage": "partial", "restored.coverage": "complete",
		"complete.logicalCount": "2", "partial.logicalCount": "1", "restored.logicalCount": "2",
	} {
		if !slices.ContainsFunc(report.Evidence.Measurements, func(sample scenario.Measurement) bool {
			return sample.Name == name && sample.Value == value && sample.Source == "worker.management"
		}) {
			t.Fatalf("missing actual %s=%s: %+v", name, value, report.Evidence.Measurements)
		}
	}
	checkManagedProcessPairs(t, report, 4)
	if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 {
		t.Fatalf("the fixed Mesh fixture left data or credentials: %+v %v", entries, err)
	}
}
