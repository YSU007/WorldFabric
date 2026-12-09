package studio

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/workload"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

const liveWorldPath = Prefix + "/live-world"

type liveWorldState struct {
	ID     string                  `json:"id"`
	Config sandbox.LiveWorldConfig `json:"config"`
	sandbox.LiveWorldProgress
	ObserversSampled int        `json:"observersSampled"`
	ObserversFresh   int        `json:"observersFresh"`
	CreatedAt        time.Time  `json:"createdAt"`
	StartedAt        *time.Time `json:"startedAt,omitempty"`
	ExpiresAt        time.Time  `json:"expiresAt"`
	Error            string     `json:"error,omitempty"`
}

type liveWorldRun struct {
	state  liveWorldState
	cancel context.CancelFunc
	done   chan struct{}
	source *Cluster
	world  *sandbox.LiveWorld
}

type liveWorldMonitor struct {
	mu        sync.Mutex
	run       *liveWorldRun
	reset     *liveWorldReset
	closing   bool
	verifying bool
}

type liveWorldReset struct {
	done      chan struct{}
	cancelled bool
}

func (s *Server) liveWorldEnabled() bool {
	return s.chaos != nil && s.sandboxAudit != nil && s.scenarios != nil && s.productionConnection == ""
}

func (s *Server) liveWorldState(w http.ResponseWriter, _ *http.Request) {
	if !s.liveWorldEnabled() {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.liveWorld.mu.Lock()
	var state *liveWorldState
	var world *sandbox.LiveWorld
	if run := s.liveWorld.run; run != nil {
		snapshot := run.state
		state, world = &snapshot, run.world
	}
	s.liveWorld.mu.Unlock()
	if world != nil {
		state.ObserversOpen = world.PlayerObserverCount()
		state.ObserversSampled, state.ObserversFresh = world.SampledPlayerObservers(time.Now())
	}
	w.Header().Set("Cache-Control", "no-store")
	write(w, struct {
		Maps    []sandbox.LiveMap    `json:"maps"`
		Presets []sandbox.LivePreset `json:"presets"`
		Session *liveWorldState      `json:"session"`
	}{sandbox.LiveMaps(), sandbox.LivePresets(), state}, nil)
}

func (s *Server) createLiveWorld(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	input := struct {
		Config          sandbox.LiveWorldConfig `json:"config"`
		ConfirmHighLoad bool                    `json:"confirmHighLoad"`
	}{Config: sandbox.DefaultLiveWorldConfig()}
	if !decode(w, r, &input) {
		return
	}
	config := input.Config
	if err := config.Validate(); err != nil || (config.RequiresHighLoadConfirmation() && !input.ConfirmHighLoad) {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	s.liveWorld.mu.Lock()
	run, ctx, history, err := s.reserveLiveWorldLocked(config)
	var state liveWorldState
	if err == nil {
		state = run.state
	}
	s.liveWorld.mu.Unlock()
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	go s.runLiveWorld(ctx, run, history)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	write(w, state, nil)
}

func (s *Server) allowLiveWorldMutation(w http.ResponseWriter, r *http.Request) bool {
	if !s.liveWorldEnabled() {
		v1.WriteError(w, v1.ErrUnsupported)
		return false
	}
	if !localhttp.Trusted(r, true) {
		v1.WriteError(w, v1.ErrForbidden)
		return false
	}
	return true
}

func (s *Server) reserveLiveWorldLocked(config sandbox.LiveWorldConfig) (*liveWorldRun, context.Context, *sandbox.ProcessHistory, error) {
	if s.root.Err() != nil || s.liveWorld.closing {
		return nil, nil, nil, v1.ErrUnavailable
	}
	if s.liveWorld.reset != nil {
		return nil, nil, nil, v1.ErrConflict
	}
	if previous := s.liveWorld.run; previous != nil {
		select {
		case <-previous.done:
		default:
			return nil, nil, nil, v1.ErrConflict
		}
	}
	select {
	case s.tests <- struct{}{}:
	default:
		return nil, nil, nil, v1.ErrUnavailable
	}
	id, err := s.sandboxAudit.begin(liveWorldExperiment, liveWorldEntryPoint)
	if err != nil {
		<-s.tests
		slog.Error("persist Live World launch audit", "error", err)
		return nil, nil, nil, v1.ErrUnavailable
	}
	now := time.Now().UTC()
	deadline := now.Add(time.Duration(config.LeaseMinutes) * time.Minute)
	ctx, cancel := context.WithDeadline(s.root, deadline)
	run := &liveWorldRun{cancel: cancel, done: make(chan struct{}), state: liveWorldState{
		ID: id, Config: config, CreatedAt: now, ExpiresAt: deadline,
		LiveWorldProgress: sandbox.LiveWorldProgress{State: "created"},
	}}
	s.liveWorld.run = run
	return run, ctx, &sandbox.ProcessHistory{}, nil
}

func (s *Server) runLiveWorld(ctx context.Context, run *liveWorldRun, history *sandbox.ProcessHistory) {
	defer close(run.done)
	defer func() { <-s.tests }()
	defer run.cancel()
	config, id := run.state.Config, run.state.ID
	world, err := s.chaos.WithProcessHistory(history).StartLiveWorld(ctx, config, func(progress sandbox.LiveWorldProgress) {
		s.liveWorld.mu.Lock()
		defer s.liveWorld.mu.Unlock()
		if run.state.State == "stopping" {
			progress.State = "stopping"
		}
		if progress.State == "running" && run.state.StartedAt == nil {
			started := time.Now().UTC()
			run.state.StartedAt = &started
		}
		run.state.LiveWorldProgress = progress
	})
	instance := ""
	if err == nil {
		instance = world.ID()
		source, sourceErr := NewCluster(world.Sources())
		if sourceErr == nil {
			s.liveWorld.mu.Lock()
			if ctx.Err() == nil {
				run.source, run.world = source, world
			}
			s.liveWorld.mu.Unlock()
			<-world.Done()
		}
		err = errors.Join(sourceErr, world.Close())
	}
	state := "stopped"
	message := ""
	switch {
	case err != nil && !errors.Is(err, context.Canceled) && !errors.Is(ctx.Err(), context.DeadlineExceeded):
		state, message = "failed", "Managed world failed during startup or execution. Check the Studio server log for the failing stage."
		slog.Error("managed Live World failed", "session", id, "error", err)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		message = "Session lease expired."
	}
	events, dropped := history.Snapshot()
	if auditErr := s.sandboxAudit.finishRun(id, state, instance, events, dropped); auditErr != nil {
		slog.Error("persist managed Live World outcome", "session", id, "error", auditErr)
	}
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	run.source, run.world = nil, nil
	run.state.State, run.state.Error, run.state.WorkersReady = state, message, 0
}

func (s *Server) stopLiveWorld(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	run := s.liveWorld.run
	if run == nil || r.PathValue("id") != run.state.ID {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	if reset := s.liveWorld.reset; reset != nil {
		reset.cancelled = true
	}
	if run.state.State != "failed" && run.state.State != "stopped" {
		run.state.State = "stopping"
		run.source, run.world = nil, nil
		run.cancel()
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) removeLiveWorldRecord(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	run := s.liveWorld.run
	if run == nil || run.state.ID != r.PathValue("id") {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	if s.liveWorld.reset != nil || run.state.State != "stopped" && run.state.State != "failed" {
		v1.WriteError(w, v1.ErrConflict)
		return
	}
	select {
	case <-run.done:
		s.liveWorld.run = nil
	default:
		v1.WriteError(w, v1.ErrConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// resetLiveWorld accepts exactly one replacement request. The replacement
// can start only after the old run has released its process and audit resources.
func (s *Server) resetLiveWorld(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	var input struct {
		Confirm bool `json:"confirm"`
	}
	if !decode(w, r, &input) {
		return
	}
	if !input.Confirm {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	s.liveWorld.mu.Lock()
	previous := s.liveWorld.run
	if previous == nil || previous.state.ID != r.PathValue("id") {
		s.liveWorld.mu.Unlock()
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	if s.liveWorld.closing || s.liveWorld.reset != nil || previous.state.State == "stopping" {
		s.liveWorld.mu.Unlock()
		v1.WriteError(w, v1.ErrConflict)
		return
	}
	pending := &liveWorldReset{done: make(chan struct{})}
	s.liveWorld.reset = pending
	if previous.state.State != "stopped" && previous.state.State != "failed" {
		previous.state.State = "stopping"
	}
	previous.source, previous.world = nil, nil
	previous.cancel()
	config := previous.state.Config
	s.liveWorld.mu.Unlock()
	go s.replaceLiveWorld(previous, pending, config)
	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) replaceLiveWorld(previous *liveWorldRun, pending *liveWorldReset, config sandbox.LiveWorldConfig) {
	defer close(pending.done)
	<-previous.done
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	s.liveWorld.reset = nil
	if pending.cancelled || s.liveWorld.closing {
		return
	}
	run, ctx, history, err := s.reserveLiveWorldLocked(config)
	if err != nil {
		previous.state.Error = "Could not restart the isolated world. Open the launcher to try again."
		return
	}
	go s.runLiveWorld(ctx, run, history)
}

func (s *Server) pauseLiveBots(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	var input struct {
		Paused *bool `json:"paused"`
	}
	if !decode(w, r, &input) {
		return
	}
	if input.Paused == nil {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	run := s.liveWorld.run
	if run == nil || run.state.ID != r.PathValue("id") {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	if run.world == nil || run.state.State != "running" {
		v1.WriteError(w, v1.ErrConflict)
		return
	}
	run.world.SetBotsPaused(*input.Paused)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) liveWorldCommand(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	if !s.livePlayerInputs.Allow(time.Now(), 32) {
		v1.WriteError(w, v1.ErrRateLimited)
		return
	}
	var input standard.Command
	if !decode(w, r, &input) {
		return
	}
	id := r.PathValue("id")
	if input.InstanceID != id || input.Target == 0 || len(input.ID) == 0 || len(input.ID) > 64 ||
		len(input.InputLease) > 32 || input.Speed != 0 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	s.liveWorld.mu.Lock()
	var world *sandbox.LiveWorld
	if run := s.liveWorld.run; run != nil && id == run.state.ID && run.state.State == "running" {
		world = run.world
	}
	s.liveWorld.mu.Unlock()
	if world == nil {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	token, err := world.ControlPlayer(ctx, workload.LivePlayerControl{
		Player: input.Target, Action: input.Action, Token: input.InputLease, Sequence: input.InputSequence, Direction: input.Vector,
	})
	result := standard.Result{CommandID: input.ID, InstanceID: id, Action: input.Action,
		Accepted: err == nil, At: time.Now().UTC(), InputLease: token}
	if input.Action == "keyboard-enter" || input.Action == "keyboard-leave" {
		slog.Info("managed Live World player control", "session", id, "player", input.Target, "action", input.Action, "accepted", err == nil)
	}
	write(w, result, livePlayerObserverError(err))
}

// restartLiveWorker acts only on a Worker registered with the currently
// running managed session. The request carries no process or endpoint handles.
func (s *Server) restartLiveWorker(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	var input struct {
		Worker  foundation.NodeID `json:"worker"`
		Confirm foundation.NodeID `json:"confirm"`
	}
	if !decode(w, r, &input) {
		return
	}
	if len(input.Worker) == 0 || len(input.Worker) > 64 || input.Worker != input.Confirm {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	s.liveWorld.mu.Lock()
	var world *sandbox.LiveWorld
	id := r.PathValue("id")
	run := s.liveWorld.run
	if run != nil && id == run.state.ID && run.state.State == "running" {
		world = run.world
	}
	s.liveWorld.mu.Unlock()
	if world == nil {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
	defer cancel()
	err := world.RestartWorker(ctx, input.Worker)
	slog.Info("managed Live World Worker restart", "session", id, "worker", input.Worker, "result", err)
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, sandbox.ErrLiveWorkerRecoveryLimit):
		v1.WriteError(w, v1.ErrConflict)
	case errors.Is(err, v1.ErrNotFound), errors.Is(err, v1.ErrConflict):
		v1.WriteError(w, err)
	default:
		v1.WriteError(w, v1.ErrUnavailable)
	}
}

// CloseLiveWorld waits for the managed process tree and isolated store to be
// removed before the Studio process closes its audit.
func (s *Server) CloseLiveWorld() {
	s.liveWorld.mu.Lock()
	s.liveWorld.closing = true
	run, reset := s.liveWorld.run, s.liveWorld.reset
	if run != nil {
		run.cancel()
	}
	s.liveWorld.mu.Unlock()
	if run != nil {
		<-run.done
	}
	if reset != nil {
		<-reset.done
	}
}

func (s *Server) liveWorldSource() *Cluster {
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	if s.liveWorld.run == nil {
		return nil
	}
	return s.liveWorld.run.source
}

func (s *Server) manageLivePlayerView(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	consumers := r.URL.Query()["consumer"]
	consumer := ""
	if len(consumers) == 1 {
		consumer = consumers[0]
	}
	nonce, decodeErr := hex.DecodeString(consumer)
	if len(consumers) > 1 || (len(consumers) != 0 && (decodeErr != nil || len(nonce) != 16)) ||
		(r.Method == http.MethodDelete && consumer == "") {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	if r.Method == http.MethodPost && !s.liveObserverActivations.Allow(time.Now(), 16) {
		v1.WriteError(w, v1.ErrRateLimited)
		return
	}
	world, player, err := s.livePlayerViewScope(r)
	if err == nil {
		if r.Method == http.MethodDelete {
			world.ReleasePlayerObservation(player, consumer)
		} else {
			ctx, cancel := context.WithTimeout(r.Context(), 2500*time.Millisecond)
			defer cancel()
			err = livePlayerObserverError(world.EnsurePlayerObservation(ctx, player, consumer))
		}
	}
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) liveWorldPlayerView(w http.ResponseWriter, r *http.Request) {
	world, player, err := s.livePlayerViewScope(r)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	frame, ok := world.PlayerFrame(foundation.WorldID(r.URL.Query().Get("world")),
		foundation.SpaceID(r.URL.Query().Get("space")), player)
	if !ok {
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	write(w, standard.ProjectMMOPlayerFrame(player, frame), nil)
}

func (s *Server) livePlayerViewScope(r *http.Request) (*sandbox.LiveWorld, foundation.EntityID, error) {
	query := r.URL.Query()
	worldID, spaceID, err := v1.ParseScope(query)
	id, idErr := strconv.ParseUint(query.Get("entity"), 10, 64)
	if err != nil || idErr != nil || id == 0 || len(query["entity"]) != 1 {
		return nil, 0, v1.ErrBadQuery
	}
	source, err := s.selected(r)
	if err != nil {
		return nil, 0, err
	}
	world := s.liveWorldForBackend(source)
	if world == nil || !world.MatchesWorld(worldID, spaceID) {
		return nil, 0, v1.ErrUnsupported
	}
	return world, foundation.EntityID(id), nil
}

func (s *Server) liveSessionID(source v1.Backend) string {
	cluster, ok := source.(*Cluster)
	if !ok || !s.liveWorldEnabled() {
		return ""
	}
	s.liveWorld.mu.Lock()
	defer s.liveWorld.mu.Unlock()
	if run := s.liveWorld.run; run != nil && run.source == cluster {
		return run.state.ID
	}
	return ""
}

func (s *Server) findLiveWorldPlayer(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	worldID, spaceID, err := v1.ParseScope(values)
	names := values["name"]
	if err != nil || len(names) > 1 || (len(names) == 1 && (names[0] == "" || len(names[0]) > 32)) {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	source, err := s.selected(r)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	world := s.liveWorldForBackend(source)
	if world == nil || !world.MatchesWorld(worldID, spaceID) {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	id, err := world.PickPlayer(values.Get("name"))
	write(w, struct {
		ID foundation.EntityID `json:"id,string"`
	}{id}, err)
}
