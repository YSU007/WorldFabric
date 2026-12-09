package studio

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
)

// ProductionObserverControl binds separate write credentials to an existing
// Gateway read origin and to the expected Gateway node identity.
type ProductionObserverControl struct {
	Source    foundation.NodeID `json:"source"`
	Origin    string            `json:"origin"`
	TokenFile string            `json:"tokenFile"`
}

type studioObserverController struct {
	source foundation.NodeID
	client *v1.Client
}

func (p *Production) connectObserverControls(gateways []managementhttp.ClientSettings, controls []ProductionObserverControl,
) (map[int]studioObserverController, error) {
	if len(controls) > len(gateways) {
		return nil, errors.New("Debug Observer control must reference configured read origins")
	}
	out := make(map[int]studioObserverController, len(controls))
	nodes := make(map[foundation.NodeID]bool, len(controls))
	for _, control := range controls {
		origin := strings.TrimSuffix(control.Origin, "/")
		index := slices.IndexFunc(gateways, func(read managementhttp.ClientSettings) bool {
			return strings.TrimSuffix(read.Origin, "/") == origin
		})
		if index < 0 || control.Source == "" || len(control.Source) > 128 || nodes[control.Source] ||
			out[index].client != nil || control.TokenFile == "" || control.TokenFile == gateways[index].TokenFile {
			return nil, errors.New("each Debug Observer controller requires a distinct Gateway source and separate write token")
		}
		settings := gateways[index]
		settings.TokenFile = control.TokenFile
		client, closeIdle, err := settings.Connect()
		if err != nil {
			return nil, err
		}
		p.idle = append(p.idle, closeIdle)
		out[index] = studioObserverController{source: control.Source, client: client}
		nodes[control.Source] = true
	}
	return out, nil
}

func (s *Server) debugController(ctx context.Context, source diagnosticSource) (*v1.Client, error) {
	control, ok := s.productionObserverControls[source.index]
	if !ok || control.source != source.cap.NodeID || !slices.Contains(source.cap.Queries, v1.DebugObserversQuery) ||
		!source.cap.Spaces[0].DebugObservers {
		return nil, v1.ErrUnsupported
	}
	return checkedObserverController(ctx, source, control, v1.DebugObserverControlAction)
}

func checkedObserverController(ctx context.Context, source diagnosticSource, control studioObserverController, action string) (*v1.Client, error) {
	caps, err := control.client.Capabilities(ctx)
	if err != nil {
		return nil, err
	}
	if caps.InstanceID != source.cap.InstanceID || caps.NodeID != source.cap.NodeID ||
		caps.NodeRole != "gateway" || caps.WorldID != source.cap.WorldID ||
		len(caps.Spaces) != 1 || caps.Spaces[0].ID != source.cap.Spaces[0].ID {
		return nil, v1.ErrNotFound
	}
	if !slices.Contains(caps.Control, action) {
		return nil, v1.ErrForbidden
	}
	return control.client, nil
}

func (s *Server) productionDebugObserverMutation(w *productionResponse, r *http.Request, principal string) {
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
	scope, command, err := v1.DecodeDebugObserverRequest(w, next)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	if _, err = s.selected(r.WithContext(ctx)); err != nil {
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
	if index == -1 {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	probe, stop := context.WithTimeout(ctx, 700*time.Millisecond)
	controller, err := s.debugController(probe, sources[index])
	stop()
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	entry := operationEntry{At: time.Now().UTC(), Principal: principal, ControlScope: scope,
		Action: v1.DebugObserverControlAction, Change: command.RequestID, DebugObserver: &debugObserverAudit{
			Source: foundation.NodeID(id), SourceInstance: instance, Action: command.Action,
			Observer: command.ID, ExpectedRevision: command.ExpectedRevision,
		}}
	auditID, err := s.operationAudit.begin(entry)
	if err != nil {
		slog.Error("studio audit write failed", "principal", principal, "connection", s.productionConnection, "phase", "begin")
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	scope.InstanceID = instance
	receipt, err := controller.ManageDebugObserver(ctx, scope, command)
	write(w, receipt, err)
	var result any
	if err == nil {
		result = receipt
	}
	if err := s.operationAudit.complete(auditID, w.status, result); err != nil {
		slog.Error("studio audit write failed", "event_id", auditID, "connection", s.productionConnection, "phase", "complete", "http_status", w.status)
	}
}
