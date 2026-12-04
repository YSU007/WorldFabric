// Package scenario runs registered Go scenarios independently of Studio.
package scenario

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const Version = "v1"

const (
	Passed  = "passed"
	Failed  = "failed"
	Blocked = "blocked"
)

const (
	Setup         = "setup"
	Command       = "command"
	Await         = "await"
	AssertionStep = "assertion"
)

var ErrUnsupported = errors.New("required runtime capability unavailable")

type Definition struct {
	SchemaVersion string        `json:"schemaVersion"`
	ID            string        `json:"id"`
	Name          string        `json:"name"`
	Description   string        `json:"description,omitempty"`
	Tags          []string      `json:"tags,omitempty"`
	RuntimeMode   string        `json:"runtimeMode"`
	Profile       string        `json:"profile"`
	Requires      []string      `json:"requires"`
	Timeout       time.Duration `json:"-"`
}

type Step struct {
	ID                string
	Name              string
	Kind              string
	ContinueOnFailure bool
	Execute           func(context.Context) error
}

type Execution struct {
	Steps      []Step
	InstanceID func() string
	Evidence   func() *RuntimeEvidence
	Cleanup    func(context.Context) error
}

type Entry struct {
	Definition
	NewExecution func() Execution
}

type Registry struct {
	entries map[string]Entry
}

// NewRegistry publishes an immutable copy of trusted Go registrations.
func NewRegistry(entries ...Entry) (*Registry, error) {
	registry := &Registry{entries: make(map[string]Entry, len(entries))}
	for _, entry := range entries {
		if entry.SchemaVersion != Version || !validID(entry.ID) || entry.Name == "" || entry.NewExecution == nil ||
			entry.Timeout <= 0 || entry.Timeout > 30*time.Minute {
			return nil, fmt.Errorf("invalid scenario registration %q", entry.ID)
		}
		if _, exists := registry.entries[entry.ID]; exists {
			return nil, fmt.Errorf("duplicate scenario registration %q", entry.ID)
		}
		entry.Requires = slices.Clone(entry.Requires)
		entry.Tags = slices.Clone(entry.Tags)
		registry.entries[entry.ID] = entry
	}
	return registry, nil
}

func (r *Registry) Definitions() []Definition {
	ids := make([]string, 0, len(r.entries))
	for id := range r.entries {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]Definition, 0, len(ids))
	for _, id := range ids {
		definition := r.entries[id].Definition
		definition.Requires = slices.Clone(definition.Requires)
		definition.Tags = slices.Clone(definition.Tags)
		out = append(out, definition)
	}
	return out
}

type Assertion struct {
	Name    string `json:"name"`
	Passed  bool   `json:"passed"`
	Details string `json:"details,omitempty"`
}

type StepResult struct {
	ID         string    `json:"id"`
	Kind       string    `json:"kind"`
	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`
	Status     string    `json:"status"`
	Assertion
}

// Measurement records an observed value from an individual run, independently
// of the Runtime's continuous diagnostics.
type Measurement struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Unit   string `json:"unit"`
	Source string `json:"source"`
}

type RuntimeEvidence struct {
	WorldID      foundation.WorldID  `json:"worldId"`
	SpaceID      foundation.SpaceID  `json:"spaceId"`
	EntityID     foundation.EntityID `json:"entityId,string,omitempty"`
	Events       []v1.Event          `json:"events,omitempty"`
	Metrics      []v1.Metric         `json:"metrics,omitempty"`
	Traces       []v1.TraceReport    `json:"traces,omitempty"`
	Measurements []Measurement       `json:"measurements,omitempty"`
}

type Report struct {
	Version    string           `json:"version"`
	Scenario   string           `json:"scenario"`
	InstanceID string           `json:"instanceId,omitempty"`
	StartedAt  time.Time        `json:"startedAt"`
	FinishedAt time.Time        `json:"finishedAt"`
	Status     string           `json:"status"`
	Passed     bool             `json:"passed"`
	Assertions []Assertion      `json:"assertions"`
	Steps      []StepResult     `json:"steps"`
	Evidence   *RuntimeEvidence `json:"evidence,omitempty"`
}

func (r *Registry) Run(ctx context.Context, id string) Report {
	return r.RunWithUpdates(ctx, id, nil)
}

// RunWithUpdates calls notify synchronously after each finished step. Notify
// should return promptly and respect the caller's cancellation.
func (r *Registry) RunWithUpdates(ctx context.Context, id string, notify func(StepResult)) (report Report) {
	report = Report{
		Version: Version, Scenario: id, StartedAt: time.Now().UTC(), Status: Passed,
		Assertions: []Assertion{}, Steps: []StepResult{},
	}
	defer func() {
		report.Passed = report.Status == Passed
		report.FinishedAt = time.Now().UTC()
	}()
	record := func(id, kind, name string, started time.Time, err error) {
		result := report.record(id, kind, name, started, err)
		if notify != nil {
			notify(result)
		}
	}
	entry, exists := r.entries[id]
	if !exists {
		record("initialize", Setup, "initialize sandbox", time.Now().UTC(), errors.New("scenario not found"))
		return
	}
	ctx, cancel := context.WithTimeout(ctx, entry.Timeout)
	defer cancel()
	execution := entry.NewExecution()
	defer func() {
		if execution.InstanceID != nil {
			report.InstanceID = execution.InstanceID()
		}
		if execution.Evidence != nil {
			report.Evidence = execution.Evidence()
		}
		if execution.Cleanup != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			start := time.Now().UTC()
			err := execution.Cleanup(cleanup)
			record("cleanup", "cleanup", "release sandbox resources", start, err)
		}
	}()
	if err := validateSteps(execution.Steps); err != nil {
		record("initialize", Setup, "validate scenario steps", time.Now().UTC(), err)
		return
	}
	for _, step := range execution.Steps {
		start := time.Now().UTC()
		err := ctx.Err()
		if err == nil {
			err = step.Execute(ctx)
		}
		if err == nil {
			err = ctx.Err()
		}
		record(step.ID, step.Kind, step.Name, start, err)
		if err != nil && (!step.ContinueOnFailure || ctx.Err() != nil || errors.Is(err, ErrUnsupported)) {
			break
		}
	}
	return
}

func (r *Report) record(id, kind, name string, started time.Time, err error) StepResult {
	result := StepResult{ID: id, Kind: kind, StartedAt: started, FinishedAt: time.Now().UTC(), Status: Passed,
		Assertion: Assertion{Name: name, Passed: err == nil}}
	if err != nil {
		result.Details = err.Error()
		result.Status = Failed
		if errors.Is(err, ErrUnsupported) {
			result.Status = Blocked
		}
		r.Status = aggregateStatus(r.Status, result.Status)
	}
	r.Assertions = append(r.Assertions, result.Assertion)
	r.Steps = append(r.Steps, result)
	return result
}

func validateSteps(steps []Step) error {
	if len(steps) == 0 || len(steps) > 128 {
		return errors.New("scenario must contain between 1 and 128 steps")
	}
	seen := make(map[string]bool, len(steps))
	for _, step := range steps {
		if !validID(step.ID) || step.ID == "cleanup" || seen[step.ID] || step.Name == "" || step.Execute == nil {
			return fmt.Errorf("invalid scenario step %q", step.ID)
		}
		switch step.Kind {
		case Setup, Command, Await, AssertionStep:
		default:
			return fmt.Errorf("invalid step kind %q", step.Kind)
		}
		seen[step.ID] = true
	}
	return nil
}

func validID(id string) bool {
	return len(id) > 0 && len(id) <= 64 && strings.IndexFunc(id, func(r rune) bool {
		return r != '-' && r != '_' && !(r >= '0' && r <= '9') && !(r >= 'a' && r <= 'z')
	}) == -1
}

// Supports checks declared capabilities against the selected runtime's advertised data.
func Supports(required, available []string) error {
	for _, name := range required {
		if !slices.Contains(available, name) {
			return fmt.Errorf("%w: %s", ErrUnsupported, name)
		}
	}
	return nil
}
