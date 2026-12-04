package scenario

import (
	"bytes"
	"encoding/xml"
	"testing"
	"time"
)

func TestJUnitPreservesScenarioOutcomes(t *testing.T) {
	start := time.Date(2026, 12, 4, 6, 0, 0, 0, time.UTC)
	finish := start.Add(1500 * time.Millisecond)
	report := Report{Scenario: "actual-profile", StartedAt: start, FinishedAt: finish, Status: Failed,
		Steps: []StepResult{
			{ID: "setup", StartedAt: start, FinishedAt: finish, Status: Passed},
			{ID: "epoch", StartedAt: start, FinishedAt: finish, Status: Failed,
				Assertion: Assertion{Name: "epoch advanced", Details: "Epoch 2 < 3 & expected newer"}},
			{ID: "metrics", StartedAt: start, FinishedAt: finish, Status: Blocked,
				Assertion: Assertion{Name: "metrics available", Details: "capability unavailable"}},
		}}
	suite := SuiteReport{Suite: "release", StartedAt: start, FinishedAt: finish, Status: Failed,
		Reports: []Report{report}, Details: "suite cancelled after a case"}
	var output bytes.Buffer
	if err := suite.WriteJUnit(&output); err != nil {
		t.Fatal(err)
	}
	var result junitReport
	if err := xml.Unmarshal(output.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Tests != 4 || result.Failures != 2 || result.Skipped != 1 || result.Time != "1.500000" {
		t.Fatalf("incorrect JUnit counters or duration: %+v", result)
	}
	cases := result.Suites[0].Cases
	if cases[0].Failure != nil || cases[0].Skipped != nil || cases[1].Failure == nil ||
		cases[1].Failure.Details != report.Steps[1].Details ||
		cases[2].Skipped == nil || cases[2].Skipped.Details != report.Steps[2].Details {
		t.Fatalf("scenario outcome did not survive XML serialization: %+v", cases)
	}
	if caseResult := result.Suites[1].Cases[0]; caseResult.Failure == nil || caseResult.Failure.Details != suite.Details {
		t.Fatalf("suite-level failure disappeared: %+v", caseResult)
	}
}
