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

const debugObserversPath = Prefix + "/observers/debug"

func (s *Server) debugObserverControl() http.HandlerFunc {
	execute := v1.DebugObserverControlHandler(func(r *http.Request) (v1.DebugObserverControlBackend, error) {
		if r.URL.Query().Has("source") || r.URL.Query().Has("sourceInstance") {
			return nil, v1.ErrBadQuery
		}
		state, backend := s.scenarios.Active()
		if backend == nil {
			return nil, v1.ErrUnavailable
		}
		if r.URL.Query().Get("instance") != state.InstanceID {
			return nil, v1.ErrNotFound
		}
		controller, ok := backend.(v1.DebugObserverControlBackend)
		if !ok {
			return nil, v1.ErrUnsupported
		}
		return controller, nil
	}, func(_ context.Context, scope v1.ControlScope, command v1.DebugObserverCommand, result v1.DebugObserverReceipt, err error) {
		slog.Info("studio sandbox observer control", "instance", scope.InstanceID, "world", scope.WorldID, "space", scope.SpaceID,
			"observer", max(command.ID, result.ID), "expected_revision", command.ExpectedRevision,
			"action", command.Action, "accepted", err == nil)
	})
	return s.protectSandboxObserverControl(execute)
}

const playerObserverPath = Prefix + "/observers/player"

func (s *Server) selectedPlayerObserver(r *http.Request) (v1.Backend, error) {
	source, err := s.selectedObserverSource(r, v1.PlayerObserverQuery)
	if err != nil {
		return nil, err
	}
	if world := s.liveWorldForBackend(source); world != nil {
		return livePlayerObserver{Backend: source, world: world, instance: r.URL.Query().Get("instance")}, nil
	}
	return source, nil
}

func (s *Server) playerObserverDensity() http.HandlerFunc {
	direct := v1.PlayerObserverDensityHandler(s.selected)
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		if !values.Has("source") && !values.Has("sourceInstance") {
			direct(w, r)
			return
		}
		source, err := s.selectedObserverSource(r, v1.PlayerObserverDensityQuery)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		// The selected Studio view and the dependent Gateway have distinct
		// incarnations. The Management handler verifies the Gateway one.
		scoped := r.Clone(r.Context())
		values.Set("instance", values.Get("sourceInstance"))
		scoped.URL.RawQuery = values.Encode()
		v1.PlayerObserverDensityHandler(func(*http.Request) (v1.Backend, error) { return source, nil })(w, scoped)
	}
}

func (s *Server) selectedDebugObserver(r *http.Request) (v1.Backend, error) {
	if r.URL.Query().Has("density") {
		return s.selectedObserverSource(r, v1.DebugObserverDensityQuery)
	}
	return s.selectedObserverSource(r, v1.DebugObserversQuery)
}

func (s *Server) selectedObserverSource(r *http.Request, query string) (v1.Backend, error) {
	values := r.URL.Query()
	source, instance := values["source"], values["sourceInstance"]
	if len(source) == 0 && len(instance) == 0 {
		backend, err := s.selected(r)
		if group, ok := backend.(*DiagnosticGroup); ok {
			return group.Backend, err
		}
		return backend, err
	}
	if len(source) != 1 || len(instance) != 1 || source[0] == "" || len(source[0]) > 128 || instance[0] == "" || len(instance[0]) > 128 {
		return nil, v1.ErrBadQuery
	}
	backend, err := s.selected(r)
	if err != nil {
		return nil, err
	}
	group, _ := backend.(*DiagnosticGroup)
	if s.productionConnection != "" {
		group = s.productionObserverSources
	}
	if group == nil {
		return nil, v1.ErrUnsupported
	}
	world, space, err := v1.ParseScope(values)
	if err != nil {
		return nil, err
	}
	return group.observerSource(r.Context(), world, space, foundation.NodeID(source[0]), instance[0], query)
}

func (s *Server) eventSource(r *http.Request) (v1.Backend, error) {
	values := r.URL.Query()
	if values.Has("playerObserver") && !values.Has("source") && !values.Has("sourceInstance") && s.liveWorldSource() != nil {
		source, err := s.selected(r)
		if err != nil {
			return nil, err
		}
		if world := s.liveWorldForBackend(source); world != nil &&
			slices.Contains(world.PlayerObserverEventSources(), foundation.NodeID(values.Get("worker"))) {
			return livePlayerObserver{Backend: source, world: world, instance: values.Get("instance")}, nil
		}
	}
	if !values.Has("source") && !values.Has("sourceInstance") {
		return s.diagnosticSource(r)
	}
	debug, player := values.Has("debugObserver"), values.Has("playerObserver")
	if debug == player || values.Get("source") != values.Get("worker") {
		return nil, v1.ErrBadQuery
	}
	query := v1.DebugObserverEventQuery
	if player {
		query = v1.PlayerObserverEventQuery
	}
	return s.selectedObserverSource(r, query)
}

func (s *Server) traceSource(r *http.Request) (v1.Backend, error) {
	if !r.URL.Query().Has("sourceInstance") {
		return s.diagnosticSource(r)
	}
	return s.selectedObserverSource(r, "trace-query")
}

func (s *Server) playerObserverControl() http.HandlerFunc {
	execute := v1.PlayerObserverControlHandler(func(r *http.Request) (v1.PlayerObserverControlBackend, error) {
		values := r.URL.Query()
		if values.Has("source") || values.Has("sourceInstance") {
			return nil, v1.ErrBadQuery
		}
		if s.liveWorldSource() != nil {
			source, err := s.selectedPlayerObserver(r)
			if err != nil {
				return nil, err
			}
			if controller, ok := source.(livePlayerObserver); ok {
				return controller, nil
			}
			return nil, v1.ErrUnavailable
		}
		state, backend := s.scenarios.Active()
		if backend == nil {
			return nil, v1.ErrUnavailable
		}
		if r.URL.Query().Get("instance") != state.InstanceID {
			return nil, v1.ErrNotFound
		}
		controller, ok := backend.(v1.PlayerObserverControlBackend)
		if !ok {
			return nil, v1.ErrUnsupported
		}
		return controller, nil
	}, func(_ context.Context, scope v1.ControlScope, command v1.PlayerObserverCommand, result v1.PlayerObserver, err error) {
		slog.Info("studio sandbox player observer control", "instance", scope.InstanceID, "world", scope.WorldID, "space", scope.SpaceID,
			"player_entity", command.Entity, "expected_revision", command.ExpectedRevision,
			"action", command.Action, "applied_revision", result.Configuration.Revision, "accepted", err == nil)
	})
	return s.protectSandboxObserverControl(execute)
}

func (s *Server) protectSandboxObserverControl(execute http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.productionConnection != "" {
			v1.WriteError(w, v1.ErrForbidden)
			return
		}
		if !s.canMutate(w, r) {
			return
		}
		if r.ContentLength < 1 || r.ContentLength > v1.MaxControlRequestSize || len(r.TransferEncoding) != 0 {
			v1.WriteError(w, v1.ErrRequestTooLarge)
			return
		}
		if !s.observerWrites.Allow(time.Now(), 12) {
			v1.WriteError(w, v1.ErrRateLimited)
			return
		}
		execute(w, r)
	}
}
