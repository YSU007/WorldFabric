package studio

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
	"distributed_world_engine/scenario/sandbox"
)

const (
	sandboxAuditVersion = "sandbox-audit/v1"
	maxSandboxAuditRuns = 16
	meshLoadExperiment  = "managed-mesh-load"
	liveWorldExperiment = "live-world"
	liveWorldEntryPoint = "live-world-sandbox"
)

type sandboxAuditEntry struct {
	ID          string                 `json:"id"`
	Experiment  string                 `json:"experiment"`
	RequestedBy string                 `json:"requestedBy"`
	EntryPoint  string                 `json:"entryPoint"`
	State       string                 `json:"state"`
	RequestedAt time.Time              `json:"requestedAt"`
	FinishedAt  *time.Time             `json:"finishedAt,omitempty"`
	InstanceID  string                 `json:"instanceId,omitempty"`
	Processes   []sandbox.ProcessEvent `json:"processes,omitempty"`
	Dropped     int                    `json:"dropped,omitempty"`
}

type sandboxAuditDocument struct {
	Version string              `json:"schemaVersion"`
	Runs    []sandboxAuditEntry `json:"runs"`
}

// SandboxAudit records confirmed local requests and the outcome observed after
// the experiment runner closes its resources. Only one Studio owns a file.
type SandboxAudit struct {
	mu   sync.Mutex
	path string
	lock *os.File
	runs []sandboxAuditEntry
}

func OpenSandboxAudit(path string) (*SandboxAudit, error) {
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	path = filepath.Join(parent, filepath.Base(path))
	lock, err := lockOperationAudit(path + ".lock")
	if err != nil {
		return nil, err
	}
	audit := &SandboxAudit{path: path, lock: lock}
	if err := audit.load(); err != nil {
		_ = audit.Close()
		return nil, err
	}
	return audit, nil
}

func (a *SandboxAudit) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lock == nil {
		return nil
	}
	err := a.lock.Close()
	a.lock = nil
	return err
}

func (a *SandboxAudit) load() error {
	var saved sandboxAuditDocument
	found, err := readPrivateAudit(a.path, &saved)
	if err != nil {
		return err
	}
	if !found {
		return a.save([]sandboxAuditEntry{})
	}
	if saved.Version != sandboxAuditVersion || saved.Runs == nil || len(saved.Runs) > maxSandboxAuditRuns {
		return errors.New("incompatible Sandbox audit format")
	}
	seen := make(map[string]bool, len(saved.Runs))
	interrupted := false
	for i := range saved.Runs {
		run := &saved.Runs[i]
		id, err := hex.DecodeString(run.ID)
		if err != nil || len(id) != 16 || seen[run.ID] || run.RequestedAt.IsZero() ||
			run.RequestedBy != "sandbox-loopback" ||
			!knownSandboxRequest(run.EntryPoint, run.Experiment) || len(run.Processes) > sandbox.MaxProcessEvents ||
			run.Dropped < 0 {
			return errors.New("invalid Sandbox audit entry")
		}
		seen[run.ID] = true
		switch run.State {
		case "running", "interrupted":
			if run.FinishedAt != nil {
				return errors.New("unfinished Sandbox audit entry includes completion")
			}
			if run.State == "running" {
				run.State, interrupted = "interrupted", true
			}
		case scenario.Passed, scenario.Failed, scenario.Blocked, "cancelled", "deadline_exceeded", "stopped":
			if run.State == "stopped" && run.EntryPoint != liveWorldEntryPoint {
				return errors.New("invalid Sandbox audit state")
			}
			if run.FinishedAt == nil || run.FinishedAt.IsZero() {
				return errors.New("terminal Sandbox audit entry lacks completion")
			}
		default:
			return errors.New("invalid Sandbox audit state")
		}
	}
	if interrupted {
		return a.save(saved.Runs)
	}
	a.runs = saved.Runs
	return nil
}

func knownSandboxRequest(entryPoint, experiment string) bool {
	switch entryPoint {
	case liveWorldEntryPoint:
		return experiment == liveWorldExperiment
	case "load-lab":
		return experiment == meshLoadExperiment
	case "chaos-lab", "test-lab":
		return slices.Contains(sandbox.Experiments(), experiment)
	default:
		return false
	}
}

func (a *SandboxAudit) save(runs []sandboxAuditEntry) error {
	if a.lock == nil {
		return errors.New("Sandbox audit is closed")
	}
	replaced, err := writePrivateAudit(a.path, sandboxAuditDocument{Version: sandboxAuditVersion, Runs: runs})
	if replaced {
		a.runs = runs
	}
	return err
}

func (a *SandboxAudit) begin(experiment, entryPoint string) (string, error) {
	if a == nil {
		return "", errors.New("Sandbox audit is required")
	}
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	entry := sandboxAuditEntry{ID: hex.EncodeToString(entropy[:]), Experiment: experiment, RequestedBy: "sandbox-loopback",
		EntryPoint: entryPoint, State: "running", RequestedAt: time.Now().UTC()}
	a.mu.Lock()
	defer a.mu.Unlock()
	runs := append([]sandboxAuditEntry{entry}, a.runs[:min(len(a.runs), maxSandboxAuditRuns-1)]...)
	return entry.ID, a.save(runs)
}

func (a *SandboxAudit) finish(id string, state string, report sandbox.RecoveryReport) error {
	return a.finishRun(id, state, report.InstanceID, report.ProcessEvents, report.ProcessEventsDropped)
}

func (a *SandboxAudit) finishRun(id, state, instance string, processes []sandbox.ProcessEvent, dropped int) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	index := slices.IndexFunc(a.runs, func(run sandboxAuditEntry) bool { return run.ID == id && run.State == "running" })
	if index < 0 {
		return errors.New("Sandbox audit has no active request")
	}
	runs := slices.Clone(a.runs)
	run := &runs[index]
	finishedAt := time.Now().UTC()
	run.State = state
	run.FinishedAt = &finishedAt
	run.InstanceID = instance
	run.Processes = processes
	run.Dropped = dropped
	return a.save(runs)
}

func (s *Server) chaosAuditHistory(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil || s.chaos == nil || s.sandboxAudit == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	audit := s.sandboxAudit
	audit.mu.Lock()
	runs := slices.Clone(audit.runs)
	audit.mu.Unlock()
	write(w, sandboxAuditDocument{Version: sandboxAuditVersion, Runs: runs}, nil)
}
