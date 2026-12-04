package scenario

import (
	"encoding/xml"
	"io"
	"strconv"
	"time"
)

type junitReport struct {
	XMLName  xml.Name     `xml:"testsuites"`
	Name     string       `xml:"name,attr"`
	Tests    int          `xml:"tests,attr"`
	Failures int          `xml:"failures,attr"`
	Skipped  int          `xml:"skipped,attr"`
	Time     string       `xml:"time,attr"`
	Suites   []junitSuite `xml:"testsuite"`
}

type junitSuite struct {
	Name      string      `xml:"name,attr"`
	Tests     int         `xml:"tests,attr"`
	Failures  int         `xml:"failures,attr"`
	Skipped   int         `xml:"skipped,attr"`
	Time      string      `xml:"time,attr"`
	Timestamp string      `xml:"timestamp,attr,omitempty"`
	Cases     []junitCase `xml:"testcase"`
}

type junitCase struct {
	Class   string        `xml:"classname,attr"`
	Name    string        `xml:"name,attr"`
	Time    string        `xml:"time,attr"`
	Failure *junitOutcome `xml:"failure,omitempty"`
	Skipped *junitOutcome `xml:"skipped,omitempty"`
}

type junitOutcome struct {
	Message string `xml:"message,attr"`
	Details string `xml:",chardata"`
}

func (r Report) WriteJUnit(out io.Writer) error {
	result := junitReport{Name: r.Scenario, Time: junitTime(r.StartedAt, r.FinishedAt)}
	result.add(r)
	return result.write(out)
}

func (r SuiteReport) WriteJUnit(out io.Writer) error {
	result := junitReport{Name: r.Suite, Time: junitTime(r.StartedAt, r.FinishedAt)}
	for _, report := range r.Reports {
		result.add(report)
	}
	if r.Details != "" {
		result.add(Report{Scenario: r.Suite, StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
			Steps: []StepResult{{ID: "suite", Status: r.Status, StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
				Assertion: Assertion{Name: "suite execution", Details: r.Details}}}})
	}
	return result.write(out)
}

func (r *junitReport) add(report Report) {
	suite := junitSuite{Name: report.Scenario, Tests: len(report.Steps), Time: junitTime(report.StartedAt, report.FinishedAt)}
	if !report.StartedAt.IsZero() {
		suite.Timestamp = report.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	for _, step := range report.Steps {
		row := junitCase{Class: report.Scenario, Name: step.ID, Time: junitTime(step.StartedAt, step.FinishedAt)}
		switch step.Status {
		case Failed:
			row.Failure = &junitOutcome{Message: step.Name, Details: step.Details}
			suite.Failures++
		case Blocked:
			row.Skipped = &junitOutcome{Message: step.Name, Details: step.Details}
			suite.Skipped++
		}
		suite.Cases = append(suite.Cases, row)
	}
	r.Tests += suite.Tests
	r.Failures += suite.Failures
	r.Skipped += suite.Skipped
	r.Suites = append(r.Suites, suite)
}

func (r junitReport) write(out io.Writer) error {
	if _, err := io.WriteString(out, xml.Header); err != nil {
		return err
	}
	encoder := xml.NewEncoder(out)
	encoder.Indent("", "  ")
	return encoder.Encode(r)
}

func junitTime(start, finish time.Time) string {
	return strconv.FormatFloat(max(0, finish.Sub(start).Seconds()), 'f', 6, 64)
}
