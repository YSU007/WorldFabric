package scenario

import (
	"context"
	"fmt"
	"time"
)

const maxSuiteCases = 32

type Suite struct {
	SchemaVersion string   `json:"schemaVersion"`
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Cases         []string `json:"cases"`
}

type SuiteReport struct {
	Version    string    `json:"version"`
	Suite      string    `json:"suite"`
	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`
	Status     string    `json:"status"`
	Passed     bool      `json:"passed"`
	Reports    []Report  `json:"reports"`
	Details    string    `json:"details,omitempty"`
}

// RunSuite runs each case in a fresh execution. A failed assertion in one case
// does not stop later cases. Cancellation stops further allocation.
func (r *Registry) RunSuite(ctx context.Context, suite Suite, notify func(string, StepResult)) (report SuiteReport) {
	report = SuiteReport{Version: Version, Suite: suite.ID, StartedAt: time.Now().UTC(), Status: Passed, Reports: []Report{}}
	defer func() {
		report.Passed = report.Status == Passed
		report.FinishedAt = time.Now().UTC()
	}()
	if err := r.ValidateSuite(suite); err != nil {
		report.Status, report.Details = Failed, err.Error()
		return
	}
	for _, id := range suite.Cases {
		if err := ctx.Err(); err != nil {
			report.Status, report.Details = Failed, err.Error()
			break
		}
		outcome := r.RunWithUpdates(ctx, id, func(step StepResult) {
			if notify != nil {
				notify(id, step)
			}
		})
		report.Reports = append(report.Reports, outcome)
		report.Status = aggregateStatus(report.Status, outcome.Status)
	}
	return
}

// ValidateSuite checks the suite and its case references against the registry.
func (r *Registry) ValidateSuite(suite Suite) error {
	if suite.SchemaVersion != Version || !validID(suite.ID) || suite.Name == "" || len(suite.Cases) == 0 || len(suite.Cases) > maxSuiteCases {
		return fmt.Errorf("invalid scenario suite %q", suite.ID)
	}
	for _, id := range suite.Cases {
		if _, exists := r.entries[id]; !exists {
			return fmt.Errorf("suite %q contains unknown scenario %q", suite.ID, id)
		}
	}
	return nil
}

func aggregateStatus(current, result string) string {
	if current == Passed || result == Failed {
		return result
	}
	return current
}
