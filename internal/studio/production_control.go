package studio

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (s *Server) productionMutation(w *productionResponse, r *http.Request, principal, operation string) {
	next := r.Clone(r.Context())
	params := next.URL.Query()
	params.Del("connection")
	next.URL.RawQuery = params.Encode()
	ctx, done := context.WithTimeout(r.Context(), 4*time.Second)
	defer done()
	entry := operationEntry{At: time.Now().UTC(), Principal: principal}
	var execute func() (any, error)
	switch operation {
	case v1.TopologyApplyAction:
		target, command, err := v1.DecodeTopologyApplyRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		fingerprint, err := command.Plan.Fingerprint()
		if err != nil {
			v1.WriteError(w, v1.ErrBadQuery)
			return
		}
		entry.ControlScope, entry.Action, entry.Change = target, v1.TopologyApplyAction, command.Plan.ChangeID
		entry.ApplyTopology = &topologyApplyAudit{ExpectedVersion: command.Plan.ExpectedVersion,
			PlanSHA256: fingerprint, AssignmentCount: len(command.Plan.Assignments)}
		execute = func() (any, error) { return s.productionControl.TopologyApply(ctx, target, command) }
	case v1.TopologyRetargetAction:
		target, command, err := v1.DecodeTopologyRetargetRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.Retarget = target, v1.TopologyRetargetAction, command.ChangeID, &command.TopologyRetargetTarget
		execute = func() (any, error) { return s.productionControl.TopologyRetarget(ctx, target, command) }
	case v1.AuthorityOffloadAction:
		target, command, err := v1.DecodeAuthorityOffloadRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.Target = target, v1.AuthorityOffloadAction, command.MigrationID, &command.AuthorityOffloadTarget
		execute = func() (any, error) { return s.productionControl.AuthorityOffload(ctx, target, command) }
	case v1.NodeAdmissionAction:
		target, command, err := v1.DecodeNodeAdmissionRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.Admission = target, v1.NodeAdmissionAction, command.RequestID, &command.NodeAdmissionTarget
		execute = func() (any, error) { return s.productionControl.NodeAdmission(ctx, target, command) }
	case v1.NodeRetirementAction:
		target, command, err := v1.DecodeNodeRetirementRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.RetirementWorker = target, v1.NodeRetirementAction, command.RequestID, command.WorkerID
		execute = func() (any, error) { return s.productionControl.NodeRetirement(ctx, target, command) }
	case v1.NodeDrainAction:
		target, command, err := v1.DecodeNodeDrainRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.Drain = target, v1.NodeDrainAction, command.RequestID, &command.NodeDrainTarget
		execute = func() (any, error) { return s.productionControl.NodeDrain(ctx, target, command) }
	case v1.EntityDespawnAction:
		target, command, err := v1.DecodeEntityDespawnRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.Despawn = target, v1.EntityDespawnAction, command.RequestID, &command.EntityDespawnTarget
		execute = func() (any, error) { return s.productionControl.EntityDespawn(ctx, target, command) }
	case v1.TraceCaptureAction:
		target, command, err := v1.DecodeTraceCaptureRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.TraceCapture = target, v1.TraceCaptureAction, command.RequestID, &command.TraceCaptureTarget
		execute = func() (any, error) { return s.productionControl.TraceCapture(ctx, target, command) }
	case v1.RecordingCaptureAction:
		target, command, err := v1.DecodeRecordingCaptureRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change, entry.Recording = target, v1.RecordingCaptureAction, command.RequestID, &command.RecordingTarget
		execute = func() (any, error) { return s.productionControl.RecordingCapture(ctx, target, command) }
	default:
		target, command, err := v1.DecodeControlRequest(w, next)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		entry.ControlScope, entry.Action, entry.Change = target, command.Action, command.Change
		execute = func() (any, error) { return s.productionControl.Control(ctx, target, command) }
	}
	if _, err := s.selected(r.WithContext(ctx)); err != nil {
		v1.WriteError(w, err)
		return
	}
	auditID, err := s.operationAudit.begin(entry)
	if err != nil {
		slog.Error("studio audit write failed", "principal", principal, "connection", s.productionConnection, "phase", "begin")
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	receipt, err := execute()
	write(w, receipt, err)
	if err != nil {
		receipt = nil
	}
	if err := s.operationAudit.complete(auditID, w.status, receipt); err != nil {
		slog.Error("studio audit write failed", "event_id", auditID, "connection", s.productionConnection, "phase", "complete", "http_status", w.status)
	}
}

func (s *Server) productionAuditHistory(w http.ResponseWriter, r *http.Request, access productionAccess) {
	query := r.URL.Query()
	ctx, done := context.WithTimeout(r.Context(), 2*time.Second)
	defer done()
	if _, err := s.selected(r.WithContext(ctx)); err != nil {
		v1.WriteError(w, err)
		return
	}
	target := v1.ControlScope{WorldID: foundation.WorldID(query.Get("world")), SpaceID: foundation.SpaceID(query.Get("space")),
		InstanceID: query.Get("instance")}
	events := slices.DeleteFunc(s.operationAudit.recent(target), func(event operationAuditEvent) bool {
		if event.Action == v1.DebugObserverControlAction {
			return !access.debugObserver
		}
		if event.Action == v1.PlayerObserverControlAction {
			return !access.playerObserver
		}
		return !access.canAudit()
	})
	write(w, events, nil)
}
