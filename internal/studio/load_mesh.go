package studio

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/sandbox"
)

type meshLoadResult struct {
	Run           benchmarkIdentity      `json:"run"`
	Report        sandbox.MeshLoadReport `json:"report"`
	CSV           string                 `json:"csv"`
	Error         string                 `json:"error,omitempty"`
	AuditID       string                 `json:"auditId"`
	AuditRecorded bool                   `json:"auditRecorded"`
}

type meshLoadArchive = benchmarkArchive[sandbox.MeshLoadConfig, sandbox.MeshLoadProgress, meshLoadResult]
type meshLoadStatus = benchmarkStatus[sandbox.MeshLoadConfig, sandbox.MeshLoadProgress]

func (s *Server) meshLoadStatus(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil || s.chaos == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.meshLoadArchive.status(w)
}

func (s *Server) meshLoadHistoryItem(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil || s.chaos == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.meshLoadArchive.historyItem(w, r.PathValue("id"))
}

func (s *Server) runMeshLoad(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	if s.chaos == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	config := sandbox.DefaultMeshLoadConfig()
	if !decode(w, r, &config) {
		return
	}
	if err := config.Validate(); err != nil {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	select {
	case s.tests <- struct{}{}:
		defer func() { <-s.tests }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(sandbox.MeshLoadTimeout + 8*time.Second)); err != nil {
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(s.root, cancel)
	defer stop()

	auditID, err := s.sandboxAudit.begin(meshLoadExperiment, "load-lab")
	if err != nil {
		slog.Error("persist Mesh benchmark request", "error", err)
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	var progress atomic.Pointer[sandbox.MeshLoadProgress]
	progress.Store(&sandbox.MeshLoadProgress{Stage: "provisioning", RoundsRequested: config.DurationMS / config.InputIntervalMS})
	run := s.meshLoadArchive.begin(config, func() sandbox.MeshLoadProgress { return *progress.Load() })
	report, err := s.chaos.RunMeshLoad(ctx, config, func(next sandbox.MeshLoadProgress) { progress.Store(&next) })
	var csv strings.Builder
	err = errors.Join(err, report.WriteCSV(&csv))
	result := meshLoadResult{Run: run.benchmarkIdentity, Report: report, CSV: csv.String(), AuditID: auditID}
	state := "passed"
	if err != nil {
		// Details about worker execution and resource paths are held in the
		// sandbox. Return a stable status along with the measured operations.
		switch {
		case errors.Is(err, context.Canceled):
			result.Error, state = "Managed Mesh benchmark cancelled", "cancelled"
		case errors.Is(err, context.DeadlineExceeded):
			result.Error, state = "Managed Mesh benchmark timed out", "deadline_exceeded"
		default:
			result.Error, state = "Managed Mesh benchmark failed", "failed"
		}
	}
	var instance string
	if report.Topology != nil {
		instance = report.Topology.Nodes[0].InstanceID
	}
	if auditErr := s.sandboxAudit.finishRun(auditID, state, instance, report.ProcessEvents, report.ProcessEventsDropped); auditErr != nil {
		slog.Error("persist Mesh benchmark outcome", "auditId", auditID, "error", auditErr)
	} else {
		result.AuditRecorded = true
	}
	s.meshLoadArchive.finish(run, result, err)
	w.Header().Set("Cache-Control", "no-store")
	write(w, result, nil)
}
