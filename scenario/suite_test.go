package scenario_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/scenario"
)

func TestSuiteFinishesLaterCasesAndRejectsInvalidSuitesBeforeAllocation(t *testing.T) {
	calls := 0
	entry := func(id string, err error) scenario.Entry {
		return scenario.Entry{
			Definition: scenario.Definition{SchemaVersion: scenario.Version, ID: id, Name: id, Timeout: time.Second},
			NewExecution: func() scenario.Execution {
				calls++
				return scenario.Execution{Steps: []scenario.Step{
					{ID: "check", Name: "check", Kind: scenario.AssertionStep, Execute: func(context.Context) error { return err }},
				}}
			},
		}
	}
	registry, err := scenario.NewRegistry(entry("first", errors.New("failed assertion")), entry("second", nil))
	if err != nil {
		t.Fatal(err)
	}
	suite := scenario.Suite{SchemaVersion: scenario.Version, ID: "local", Name: "Local", Cases: []string{"first", "unknown"}}
	if report := registry.RunSuite(context.Background(), suite, nil); report.Passed || calls != 0 || len(report.Reports) != 0 {
		t.Fatalf("invalid suite allocated resources: %+v", report)
	}
	suite.Cases[1] = "second"
	var notifications []string
	report := registry.RunSuite(context.Background(), suite, func(id string, step scenario.StepResult) {
		notifications = append(notifications, id+":"+step.Status)
	})
	if report.Status != scenario.Failed || calls != 2 || len(report.Reports) != 2 ||
		!report.Reports[1].Passed || len(notifications) != 2 || notifications[0] != "first:failed" || notifications[1] != "second:passed" {
		t.Fatalf("invalid suite result or notifications: %+v %+v", report, notifications)
	}
}
