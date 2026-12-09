package studio

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const playerObserverConfirmationHeader = "X-WorldFabric-Confirm-Player-Observer"

func (s *Server) playerController(ctx context.Context, source diagnosticSource) (*v1.Client, error) {
	control, ok := s.productionPlayerObserverControls[source.index]
	if !ok || control.source != source.cap.NodeID || !slices.Contains(source.cap.Queries, v1.PlayerObserverQuery) ||
		!source.cap.Spaces[0].PlayerObservers {
		return nil, v1.ErrUnsupported
	}
	return checkedObserverController(ctx, source, control, v1.PlayerObserverControlAction)
}

func (s *Server) productionPlayerObserverMutation(w *productionResponse, r *http.Request, principal string) {
	ctx, finish := context.WithTimeout(r.Context(), 3*time.Second)
	defer finish()
	query := r.URL.Query()
	id, instance := query.Get("source"), query.Get("sourceInstance")
	if len(query) != 6 || len(query["source"]) != 1 || id == "" || len(id) > 128 ||
		len(query["sourceInstance"]) != 1 || instance == "" || len(instance) > 128 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}

	next := r.Clone(ctx)
	query.Del("connection")
	query.Del("source")
	query.Del("sourceInstance")
	next.URL.RawQuery = query.Encode()
	scope, command, err := v1.DecodePlayerObserverRequest(w, next)
	if err == nil {
		err = command.Validate()
	}
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	confirm := r.Header.Values(playerObserverConfirmationHeader)
	confirmation := fmt.Sprintf("%s/%s/%d/%d", instance, command.Action, command.Entity, command.ExpectedRevision)
	if len(confirm) != 1 || confirm[0] != confirmation {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	if _, err := s.selected(r.WithContext(ctx)); err != nil {
		v1.WriteError(w, err)
		return
	}
	if !s.observerWrites.Allow(time.Now(), 12) {
		v1.WriteError(w, v1.ErrRateLimited)
		return
	}
	sources, err := s.productionObserverSources.worldSources(ctx, scope.WorldID, scope.SpaceID)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	index := slices.IndexFunc(sources, func(source diagnosticSource) bool {
		return source.cap.NodeID == foundation.NodeID(id) && source.cap.InstanceID == instance
	})
	if index < 0 {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	probe, stop := context.WithTimeout(ctx, 700*time.Millisecond)
	controller, err := s.playerController(probe, sources[index])
	stop()
	if err != nil {
		v1.WriteError(w, err)
		return
	}

	entry := operationEntry{At: time.Now().UTC(), Principal: principal, ControlScope: scope,
		Action: v1.PlayerObserverControlAction, PlayerObserver: &playerObserverAudit{
			Source: foundation.NodeID(id), SourceInstance: instance, Action: command.Action,
			Entity: command.Entity, ExpectedRevision: command.ExpectedRevision,
		}}
	auditID, err := s.operationAudit.begin(entry)
	if err != nil {
		slog.Error("studio audit write failed", "principal", principal, "connection", s.productionConnection, "phase", "begin")
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	scope.InstanceID = instance
	report, err := controller.ManagePlayerObserver(ctx, scope, command)
	write(w, report, err)
	var receipt any
	if err == nil {
		receipt = report
	}
	if err := s.operationAudit.complete(auditID, w.status, receipt); err != nil {
		slog.Error("studio audit write failed", "event_id", auditID, "connection", s.productionConnection, "phase", "complete", "http_status", w.status)
	}
}
