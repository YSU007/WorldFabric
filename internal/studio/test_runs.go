package studio

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/sandbox"
)

const maxTestHistory = 12

type testRun struct {
	ID            string                `json:"id"`
	Scenario      *scenario.Report      `json:"scenario,omitempty"`
	Suite         *scenario.SuiteReport `json:"suite,omitempty"`
	AuditID       string                `json:"auditId,omitempty"`
	AuditRecorded *bool                 `json:"auditRecorded,omitempty"`
}

type testHistory struct {
	mu     sync.Mutex
	next   uint64
	recent []testRun
}

func (h *testHistory) add(run testRun) testRun {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.next++
	run.ID = strconv.FormatUint(h.next, 10)
	if len(h.recent) == maxTestHistory {
		h.recent = h.recent[:maxTestHistory-1]
	}
	h.recent = append(h.recent, testRun{})
	copy(h.recent[1:], h.recent[:len(h.recent)-1])
	h.recent[0] = run
	return run
}

func (s *Server) recentTests(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.history.mu.Lock()
	recent := slices.Clone(s.history.recent)
	s.history.mu.Unlock()
	if recent == nil {
		recent = []testRun{}
	}
	write(w, recent, nil)
}

func (s *Server) testJUnit(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	id := r.PathValue("id")
	s.history.mu.Lock()
	i := slices.IndexFunc(s.history.recent, func(run testRun) bool { return run.ID == id })
	if i == -1 {
		s.history.mu.Unlock()
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	run := s.history.recent[i]
	s.history.mu.Unlock()
	var encoded bytes.Buffer
	var err error
	if run.Suite != nil {
		err = run.Suite.WriteJUnit(&encoded)
	} else {
		err = run.Scenario.WriteJUnit(&encoded)
	}
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Disposition", "attachment; filename=worldfabric-test-"+run.ID+".xml")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(encoded.Bytes())
}

func (s *Server) listVerificationScenarios(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	type verificationDefinition struct {
		scenario.Definition
		Managed bool `json:"managed,omitempty"`
	}
	available := []any{}
	for _, definition := range s.scenarioCatalog.Definitions() {
		available = append(available, definition)
	}
	if s.chaos != nil {
		for _, definition := range s.chaos.Definitions() {
			available = append(available, verificationDefinition{Definition: definition, Managed: true})
		}
	}
	write(w, available, nil)
}

func (s *Server) listSuites(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	write(w, s.scenarioCatalog.Suites(), nil)
}

type testUpdate struct {
	Type     string               `json:"type"`
	Scenario string               `json:"scenario,omitempty"`
	Step     *scenario.StepResult `json:"step,omitempty"`
	Run      *testRun             `json:"run,omitempty"`
}

func (s *Server) watchTests(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input struct {
		Scenario   string `json:"scenario"`
		Suite      string `json:"suite"`
		Experiment string `json:"experiment"`
		Confirm    bool   `json:"confirm"`
	}
	if !decode(w, r, &input) {
		return
	}
	count := 0
	for _, candidate := range [...]string{input.Scenario, input.Suite, input.Experiment} {
		if candidate != "" {
			count++
		}
	}
	if count != 1 || (input.Experiment != "" && (!input.Confirm || !slices.Contains(sandbox.Experiments(), input.Experiment))) {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	if input.Experiment != "" && (s.chaos == nil || !slices.Contains(s.chaos.Experiments(), input.Experiment)) {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	select {
	case s.tests <- struct{}{}:
		defer func() { <-s.tests }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}

	limit := s.scenarioCatalog.ScenarioTimeout(input.Scenario)
	switch {
	case input.Experiment != "":
		limit = 40 * time.Second
	case input.Suite != "":
		limit = s.scenarioCatalog.SuiteTimeout(input.Suite)
	}
	ctx, cancel := context.WithTimeout(r.Context(), limit)
	defer cancel()
	stop := context.AfterFunc(s.root, cancel)
	defer stop()
	var auditID string
	if input.Experiment != "" {
		var err error
		auditID, err = s.sandboxAudit.begin(input.Experiment, "test-lab")
		if err != nil {
			slog.Error("persist Sandbox test request", "experiment", input.Experiment, "error", err)
			v1.WriteError(w, v1.ErrUnavailable)
			return
		}
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	control := http.NewResponseController(w)
	encoder := json.NewEncoder(w)
	emit := func(update testUpdate) error {
		if err := control.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
			return err
		}
		if err := encoder.Encode(update); err != nil {
			return err
		}
		if err := control.Flush(); err != nil {
			return err
		}
		return control.SetWriteDeadline(time.Time{})
	}
	if err := emit(testUpdate{Type: "started"}); err != nil {
		if auditID != "" {
			s.finishExperimentAudit(auditID, "cancelled", sandbox.RecoveryReport{})
		}
		return
	}
	streamOpen := true
	update := func(id string, step scenario.StepResult) {
		if streamOpen {
			streamOpen = emit(testUpdate{Type: "step", Scenario: id, Step: &step}) == nil
			if !streamOpen {
				cancel()
			}
		}
	}
	var run testRun
	switch {
	case input.Experiment != "":
		report, recorded := s.runManagedExperiment(ctx, input.Experiment, auditID, func(step scenario.StepResult) {
			update(input.Experiment, step)
		})
		result := report.VerificationReport()
		run.Scenario, run.AuditID, run.AuditRecorded = &result, auditID, &recorded
	case input.Suite != "":
		report := s.scenarioCatalog.VerifySuite(ctx, input.Suite, update)
		run.Suite = &report
	default:
		report := s.scenarioCatalog.Verify(ctx, input.Scenario, func(step scenario.StepResult) {
			update(input.Scenario, step)
		})
		run.Scenario = &report
	}
	run = s.history.add(run)
	if streamOpen {
		_ = emit(testUpdate{Type: "finished", Run: &run})
	}
}
