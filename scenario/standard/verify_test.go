package standard

import (
	"context"
	"slices"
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

func TestDebugObserverScenarioUsesSharedRunner(t *testing.T) {
	report := (*Catalog)(nil).Verify(context.Background(), debugObserverScenario, nil)
	if !report.Passed || report.Status != scenario.Passed || report.InstanceID == "" || report.Evidence == nil ||
		len(report.Evidence.Events) == 0 {
		t.Fatalf("invalid Debug Observer scenario report: %+v", report)
	}
	for _, id := range []string{"radius", "hysteresis", "membership-limit", "observer-comparison", "revision-resync",
		"player-isolation", "moving-observer", "resource-cleanup", "cleanup"} {
		if !slices.ContainsFunc(report.Steps, func(step scenario.StepResult) bool { return step.ID == id && step.Passed }) {
			t.Fatalf("missing Debug Observer assertion %s: %+v", id, report.Steps)
		}
	}
}

func TestPlayerObserverScenarioUsesSharedRunner(t *testing.T) {
	catalog := (*Catalog)(nil)
	if !slices.ContainsFunc(catalog.Definitions(), func(definition Definition) bool {
		return definition.ID == playerObserverScenario && definition.Mode == "sandbox"
	}) {
		t.Fatal("Player Observer scenario cannot be discovered by Test Lab and wfctl")
	}
	report := catalog.Verify(context.Background(), playerObserverScenario, nil)
	if !report.Passed || report.Status != scenario.Passed || report.InstanceID == "" || report.Evidence == nil {
		t.Fatalf("invalid Player Observer scenario report: %+v", report)
	}
	for _, id := range []string{"retain-member", "remove-member", "membership-limit", "revision-conflict",
		"reset-defaults", "native-membership", "visibility-policy", "cleanup"} {
		if !slices.ContainsFunc(report.Steps, func(step scenario.StepResult) bool { return step.ID == id && step.Passed }) {
			t.Fatalf("missing Player Observer assertion %s: %+v", id, report.Steps)
		}
	}
	var closed bool
	for _, event := range report.Evidence.Events {
		if event.Type == "observer.closed" && event.EventOrigin == "native.runtime" && event.InstanceID == report.InstanceID {
			closed = true
		}
	}
	if !closed {
		t.Fatalf("the isolated Player Observer lifecycle did not record cleanup: %+v", report.Evidence.Events)
	}
}
