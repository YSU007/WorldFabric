// Package studio connects the workbench to the WorldFabric Management API.
package studio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/studio/scenarios"
	v1 "distributed_world_engine/management/v1"
)

const Prefix = "/studio/v1"

type Server struct {
	root      context.Context
	upstream  v1.Backend
	scenarios *scenarios.Runner
	interval  time.Duration
	streams   chan struct{}
	tests     chan struct{}
	telemetry telemetry
}

func New(root context.Context, upstream v1.Backend, runner *scenarios.Runner, interval time.Duration) *Server {
	return &Server{root: root, upstream: upstream, scenarios: runner,
		interval: max(100*time.Millisecond, interval), streams: make(chan struct{}, 8), tests: make(chan struct{}, 1)}
}

func (s *Server) Handler(static http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+Prefix+"/capabilities", s.getCapabilities)
	mux.HandleFunc("GET "+Prefix+"/entity/{id}", s.getEntity)
	mux.HandleFunc("GET "+Prefix+"/entity/{id}/receipt", v1.ReceiptHandler(s.selected))
	mux.HandleFunc("GET "+Prefix+"/diagnostics", s.getDiagnostics)
	mux.HandleFunc("GET "+Prefix+"/diagnostics/history", s.getDiagnostics)
	mux.HandleFunc("GET "+Prefix+"/stream", s.stream)
	mux.HandleFunc("GET "+Prefix+"/scenarios", s.listScenarios)
	mux.HandleFunc("POST "+Prefix+"/scenario", s.loadScenario)
	mux.HandleFunc("DELETE "+Prefix+"/scenario", s.stopScenario)
	mux.HandleFunc("POST "+Prefix+"/command", s.command)
	mux.HandleFunc("POST "+Prefix+"/verify", s.verifyScenario)
	mux.HandleFunc("GET "+Prefix+"/player-view", s.playerView)
	mux.HandleFunc("GET "+Prefix+"/troop", s.troop)
	mux.HandleFunc("GET "+Prefix+"/scenario-events", s.scenarioEvents)
	mux.HandleFunc("/studio/", http.NotFound)
	mux.Handle("/", static)
	return localhttp.Guard(mux)
}

func (s *Server) active() (scenarios.State, v1.Backend) {
	if s.scenarios != nil {
		if run, source := s.scenarios.Active(); source != nil {
			return run, source
		}
	}
	return scenarios.State{}, s.upstream
}

type connection struct {
	*v1.Capabilities
	StudioMode string           `json:"studioMode"`
	Scenario   *scenarios.State `json:"scenario,omitempty"`
}

func (s *Server) getCapabilities(w http.ResponseWriter, r *http.Request) {
	state, source := s.active()
	result := connection{StudioMode: "development"}
	if s.scenarios != nil {
		result.StudioMode = "sandbox"
	}
	if state.InstanceID != "" {
		result.Scenario = &state
	}
	if source == nil {
		write(w, result, nil)
		return
	}
	caps, err := source.Capabilities(r.Context())
	result.Capabilities = &caps
	write(w, result, err)
}

func (s *Server) selected(r *http.Request) (v1.Backend, error) {
	state, source := s.active()
	expected := r.URL.Query().Get("instance")
	if expected == "" || len(expected) > 128 {
		return nil, v1.ErrBadQuery
	}
	if source == nil {
		return nil, v1.ErrUnavailable
	}
	if state.InstanceID != "" {
		if state.InstanceID != expected {
			return nil, v1.ErrNotFound
		}
		return source, nil
	}
	caps, err := source.Capabilities(r.Context())
	if err != nil {
		return nil, err
	}
	if caps.InstanceID != expected {
		return nil, v1.ErrNotFound
	}
	return source, nil
}

func (s *Server) getEntity(w http.ResponseWriter, r *http.Request) {
	wid, sid, err := v1.ParseScope(r.URL.Query())
	id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || parseErr != nil || id == 0 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	source, err := s.selected(r)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	out, err := source.Entity(r.Context(), wid, sid, foundation.EntityID(id))
	write(w, out, err)
}

func (s *Server) getDiagnostics(w http.ResponseWriter, r *http.Request) {
	wid, sid, err := v1.ParseScope(r.URL.Query())
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	source, err := s.selected(r)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	series, err := s.telemetry.sample(r.Context(), metricScope{r.URL.Query().Get("instance"), wid, sid}, source)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	if r.URL.Path == Prefix+"/diagnostics/history" {
		if len(series) > 32 {
			series = series[len(series)-32:]
		}
		write(w, series, nil)
		return
	}
	write(w, series[len(series)-1], nil)
}

func (s *Server) listScenarios(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	write(w, scenarios.Definitions(), nil)
}

func (s *Server) canMutate(w http.ResponseWriter, r *http.Request) bool {
	if !localhttp.Trusted(r, true) {
		http.Error(w, "permission denied", http.StatusForbidden)
		return false
	}
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return false
	}
	return true
}

func (s *Server) loadScenario(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input struct {
		ID string `json:"id"`
	}
	if !decode(w, r, &input) {
		return
	}
	out, err := s.scenarios.Load(r.Context(), input.ID)
	write(w, out, err)
}

func (s *Server) stopScenario(w http.ResponseWriter, r *http.Request) {
	if s.canMutate(w, r) {
		s.scenarios.Stop()
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) verifyScenario(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input struct {
		ID string `json:"id"`
	}
	if !decode(w, r, &input) {
		return
	}
	select {
	case s.tests <- struct{}{}:
		defer func() { <-s.tests }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	report := scenarios.Verify(ctx, input.ID)
	write(w, report, nil)
}

func (s *Server) command(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input scenarios.Command
	if !decode(w, r, &input) {
		return
	}
	out, err := s.scenarios.Command(r.Context(), input)
	write(w, out, err)
}

func (s *Server) playerView(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	out, err := s.scenarios.PlayerView(r.Context(), r.URL.Query().Get("instance"))
	write(w, out, err)
}

func (s *Server) scenarioEvents(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	result, err := s.scenarios.Events(r.URL.Query().Get("instance"))
	write(w, result, err)
}

func (s *Server) troop(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	out, err := s.scenarios.Troop(r.Context(), r.URL.Query().Get("instance"))
	write(w, out, err)
}

func decode(w http.ResponseWriter, r *http.Request, out any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil || d.Decode(new(any)) != io.EOF {
		v1.WriteError(w, v1.ErrBadQuery)
		return false
	}
	return true
}

func write(w http.ResponseWriter, out any, err error) {
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	v1.WriteJSON(w, out)
}
