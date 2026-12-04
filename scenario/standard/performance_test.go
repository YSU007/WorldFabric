package standard

import (
	"context"
	"slices"
	"strconv"
	"testing"

	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/load"
)

func TestPerformanceRegressionUsesRuntimeAndManagement(t *testing.T) {
	report := Verify(context.Background(), performanceDefinition().ID)
	if !report.Passed || report.Status != scenario.Passed || len(report.Steps) != 3 ||
		report.Evidence == nil || report.Evidence.WorldID != load.WorldID || report.Evidence.SpaceID != load.SpaceID {
		t.Fatalf("real performance scenario did not verify the expected workload: %+v", report)
	}
	checks := []string{"runtime-only.completed_ticks", "management-idle.tick_execution_p95",
		"management-live.validated_viewports", "management-live.management_response_p95"}
	for _, name := range checks {
		index := slices.IndexFunc(report.Evidence.Measurements, func(value scenario.Measurement) bool { return value.Name == name })
		if index < 0 {
			t.Fatalf("missing observed statistic %q", name)
		}
		value := report.Evidence.Measurements[index]
		n, err := strconv.ParseUint(value.Value, 10, 64)
		if err != nil || n == 0 || value.Source != "scenario.load" {
			t.Fatalf("invalid observed statistic: %+v", value)
		}
	}
}
