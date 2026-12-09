package studio

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/sandbox"
)

func (s *Server) readLiveWorldPlayers(w http.ResponseWriter, r *http.Request) {
	if !s.liveWorldEnabled() {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.liveWorld.mu.Lock()
	run := s.liveWorld.run
	var world *sandbox.LiveWorld
	var cluster *Cluster
	if run != nil && run.state.ID == r.PathValue("id") && run.state.State == "running" {
		world, cluster = run.world, run.source
	}
	s.liveWorld.mu.Unlock()
	if world == nil || cluster == nil {
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	if value := r.PathValue("entity"); value != "" {
		id, err := strconv.ParseUint(value, 10, 64)
		if err != nil || id == 0 || len(r.URL.Query()) != 0 {
			v1.WriteError(w, v1.ErrBadQuery)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		worldID, spaceID := world.Scope()
		view, err := cluster.Entity(ctx, worldID, spaceID, foundation.EntityID(id))
		if err == nil && view.Kind != "player" {
			err = v1.ErrNotFound
		}
		w.Header().Set("Cache-Control", "no-store")
		write(w, view, err)
		return
	}
	query := r.URL.Query()
	offset, err := playerRosterInt(query["offset"], 0)
	limit, limitErr := playerRosterInt(query["limit"], 64)
	for key := range query {
		if key != "offset" && key != "limit" {
			v1.WriteError(w, v1.ErrBadQuery)
			return
		}
	}
	if err != nil || limitErr != nil || offset > 10_000 || limit < 1 || limit > 128 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	write(w, world.PlayerRoster(offset, limit), nil)
}

func playerRosterInt(values []string, fallback int) (int, error) {
	if len(values) == 0 {
		return fallback, nil
	}
	if len(values) != 1 || values[0] == "" {
		return 0, v1.ErrBadQuery
	}
	value, err := strconv.ParseUint(values[0], 10, 16)
	if err != nil {
		return 0, v1.ErrBadQuery
	}
	return int(value), nil
}
