package standard

import (
	"context"
	"testing"

	"distributed_world_engine/scenario"
)

func TestRegisteredScenariosUseRealRuntime(t *testing.T) {
	for _, definition := range Definitions() {
		if definition.ID == idempotentCommandScenario {
			continue
		}
		t.Run(definition.ID, func(t *testing.T) {
			t.Parallel()
			report := Verify(context.Background(), definition.ID)
			if !report.Passed || report.Status != scenario.Passed || report.InstanceID == "" ||
				len(report.Steps) < 11 || len(report.Assertions) != len(report.Steps) {
				t.Fatalf("invalid runtime scenario report: %+v", report)
			}
			for _, step := range report.Steps {
				if !step.Passed || step.FinishedAt.Before(step.StartedAt) {
					t.Fatalf("invalid step result: %+v", step)
				}
			}
			if report.Evidence == nil || report.Evidence.WorldID == "" || report.Evidence.EntityID == 0 ||
				len(report.Evidence.Events) == 0 || len(report.Evidence.Metrics) != 2 {
				t.Fatalf("scenario omitted real runtime evidence: %+v", report.Evidence)
			}
			if report.Steps[len(report.Steps)-1].ID != "cleanup" {
				t.Fatal("missing sandbox cleanup")
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			cancelled := Verify(ctx, definition.ID)
			if cancelled.Status != scenario.Failed || cancelled.InstanceID != "" || cancelled.Steps[0].ID != "initialize" {
				t.Fatalf("cancelled test acquired resources: %+v", cancelled)
			}
		})
	}
}
