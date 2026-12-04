package studio

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/sandbox"
)

// WithChaosSandbox installs the optional local experiment binaries while the
// Studio server is being constructed.
func WithChaosSandbox(binaries sandbox.Binaries, audit *SandboxAudit) ServerOption {
	return func(server *Server) {
		server.chaos = &binaries
		server.sandboxAudit = audit
	}
}

type experimentMonitor struct {
	mu         sync.Mutex
	experiment string
	state      string
	history    *sandbox.ProcessHistory
}

func (m *experimentMonitor) begin(id string) *sandbox.ProcessHistory {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.experiment, m.state, m.history = id, "running", &sandbox.ProcessHistory{}
	return m.history
}

func (m *experimentMonitor) finish(state string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = state
}

func (s *Server) getChaosStatus(w http.ResponseWriter, _ *http.Request) {
	if s.chaos == nil || s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	m := &s.chaosRun
	m.mu.Lock()
	state, experiment, history := m.state, m.experiment, m.history
	m.mu.Unlock()
	processes := []sandbox.ProcessEvent{}
	var dropped int
	if history != nil {
		events, lost := history.Snapshot()
		processes = append(processes, events...)
		dropped = lost
	} else {
		state = "idle"
	}
	write(w, struct {
		Experiment string                 `json:"experiment,omitempty"`
		State      string                 `json:"state"`
		Processes  []sandbox.ProcessEvent `json:"processes"`
		Dropped    int                    `json:"dropped,omitempty"`
	}{Experiment: experiment, State: state, Processes: processes, Dropped: dropped}, nil)
}

func (s *Server) runChaos(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	if s.chaos == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	var input struct {
		ID      string `json:"id"`
		Confirm bool   `json:"confirm"`
	}
	if !decode(w, r, &input) {
		return
	}
	if !slices.Contains(sandbox.Experiments(), input.ID) || !input.Confirm {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	if !slices.Contains(s.chaos.Experiments(), input.ID) {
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
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(42 * time.Second)); err != nil {
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(s.root, cancel)
	defer stop()
	auditID, err := s.sandboxAudit.begin(input.ID, "chaos-lab")
	if err != nil {
		slog.Error("persist Sandbox experiment request", "experiment", input.ID, "error", err)
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	report, auditRecorded := s.runManagedExperiment(ctx, input.ID, auditID, nil)
	write(w, struct {
		sandbox.RecoveryReport
		AuditID       string `json:"auditId"`
		AuditRecorded bool   `json:"auditRecorded"`
	}{RecoveryReport: report, AuditID: auditID, AuditRecorded: auditRecorded}, nil)
}

func (s *Server) finishExperimentAudit(id, state string, report sandbox.RecoveryReport) bool {
	if err := s.sandboxAudit.finish(id, state, report); err != nil {
		slog.Error("persist Sandbox experiment outcome", "auditId", id, "error", err)
		return false
	}
	return true
}

func (s *Server) runManagedExperiment(ctx context.Context, id, auditID string, update func(scenario.StepResult)) (sandbox.RecoveryReport, bool) {
	history := s.chaosRun.begin(id)
	report := s.chaos.WithProcessHistory(history).Run(ctx, id, update)
	state := report.Status
	if report.StopReason != "" {
		state = report.StopReason
	}
	recorded := s.finishExperimentAudit(auditID, state, report)
	s.chaosRun.finish(state)
	return report, recorded
}
