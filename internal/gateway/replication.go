package gateway

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

// ObserveRequest acknowledges a reliable frame. Resync requests a new reset
// sequence irrespective of Ack.
type ObserveRequest struct {
	Ack    uint64 `json:"ack"`
	Resync bool   `json:"resync,omitempty"`
}

type Vec2 struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

// ObserveResponse can carry a pending reliable frame and an independently
// replaceable position set. Clients keep the newest PositionSequence.
type ObserveResponse struct {
	Reliable         *ReliableFrame   `json:"reliable,omitempty"`
	PositionSequence uint64           `json:"position_sequence"`
	Positions        []PositionUpdate `json:"positions"`
}

// ReliableFrame advances the public baseline only when its sequence is acknowledged.
type ReliableFrame struct {
	Sequence uint64           `json:"sequence"`
	Reset    bool             `json:"reset"`
	Changes  []ReliableChange `json:"changes"`
}

type ReliableChange struct {
	Kind   interest.ChangeKind `json:"kind"`
	Entity foundation.EntityID `json:"entity"`
	State  *EntityState        `json:"state,omitempty"`
}

type EntityState struct {
	Kind       string            `json:"kind"`
	Components map[string][]byte `json:"components,omitempty"`
}

type PositionUpdate struct {
	Entity   foundation.EntityID `json:"entity"`
	Version  foundation.Version  `json:"version"`
	Position Vec2                `json:"position"`
}

type pendingFrame struct {
	frame ReliableFrame
	next  map[foundation.EntityID]EntityState
}

type replicaStream struct {
	acked       uint64
	reliableSeq uint64
	positionSeq uint64
	baseline    map[foundation.EntityID]EntityState
	pending     *pendingFrame
	seen        map[foundation.EntityID]foundation.Version
}

var (
	errAck            = errors.New("unknown reliable acknowledgement")
	errProjection     = errors.New("invalid game projection")
	errObserveBudget  = errors.New("observation exceeds gateway limits")
	errStreamSequence = errors.New("session sequence exhausted")
)

func (g *Gateway) observe(w http.ResponseWriter, r *http.Request, player *session, _ [sha256.Size]byte) {
	var request ObserveRequest
	if !readRequest(w, r, &request) {
		return
	}
	stream := player.stream
	if err := stream.acknowledge(request); err != nil {
		mesh.WriteError(w, http.StatusConflict, "resync_required", "unknown reliable acknowledgement")
		return
	}
	previous := make(map[foundation.EntityID]struct{}, len(stream.seen))
	for id := range stream.seen {
		previous[id] = struct{}{}
	}
	ctx, finish := telemetry.StartLinkedSpan(r.Context(), "gateway.observe.projection", player.admissionSpan)
	var started time.Time
	if g.observationEvents != nil {
		started = time.Now()
	}
	views, metadata, err := g.observeSession(ctx, player, previous)
	defer func() { finish(err) }()
	if err != nil {
		writeGameError(w, err)
		return
	}
	response, err := stream.update(views, g.config)
	if err != nil {
		observationError(w, err)
		return
	}
	data, err := json.Marshal(response)
	if err != nil {
		observationError(w, err)
		return
	}
	if len(data) > g.config.MaxFrameBytes {
		err = errObserveBudget
		observationError(w, err)
		return
	}
	// Commit before writing the response so a lost response can be replayed.
	first := player.stream.positionSeq == 0
	player.stream = stream
	if g.observationEvents != nil {
		g.recordObservation(ctx, player, previous, first, request.Resync, metadata, time.Since(started), uint64(len(data)))
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func (s *replicaStream) acknowledge(r ObserveRequest) error {
	switch {
	case r.Resync:
		s.pending = nil
		s.baseline = nil
	case r.Ack == s.acked:
	case s.pending != nil && r.Ack == s.pending.frame.Sequence:
		s.acked, s.baseline = r.Ack, s.pending.next
		s.pending = nil
	default:
		return errAck
	}
	return nil
}

func (s *replicaStream) update(views []entity.View, config Config) (ObserveResponse, error) {
	current, err := s.projection(views, config)
	if err != nil {
		return ObserveResponse{}, err
	}

	if s.pending != nil && !s.pending.replayAllowed(current) {
		// Remove a superseded frame before retransmitting data the
		// current authorized projection no longer permits.
		s.pending = nil
		s.baseline = nil
	}
	if s.pending == nil {
		baseline := s.baseline
		reset := baseline == nil
		changes := reliableChanges(baseline, current)
		if reset || len(changes) > 0 {
			if s.reliableSeq == math.MaxUint64 {
				return ObserveResponse{}, errStreamSequence
			}
			s.reliableSeq++
			s.pending = &pendingFrame{
				frame: ReliableFrame{Sequence: s.reliableSeq, Reset: reset, Changes: changes},
				next:  nextBaseline(baseline, current, changes),
			}
		}
	}
	if s.positionSeq == math.MaxUint64 {
		return ObserveResponse{}, errStreamSequence
	}
	s.positionSeq++
	response := ObserveResponse{PositionSequence: s.positionSeq, Positions: make([]PositionUpdate, 0, len(current))}
	known := s.baseline
	if s.pending != nil {
		response.Reliable = &s.pending.frame
		known = s.pending.next
	}
	seen := make(map[foundation.EntityID]foundation.Version, len(current))
	for id, view := range current {
		seen[id] = view.Version
		if _, exists := known[id]; exists {
			response.Positions = append(response.Positions, PositionUpdate{
				Entity: id, Version: view.Version, Position: Vec2(view.Position),
			})
		}
	}
	slices.SortFunc(response.Positions, func(a, b PositionUpdate) int { return cmp.Compare(a.Entity, b.Entity) })
	s.seen = seen
	return response, nil
}

func (s *replicaStream) projection(views []entity.View, config Config) (map[foundation.EntityID]entity.View, error) {
	if len(views) > config.MaxEntities {
		return nil, errObserveBudget
	}
	current := make(map[foundation.EntityID]entity.View, len(views))
	// Leave room for encoded string escapes and base64 before copying data.
	remaining := config.MaxFrameBytes
	for _, view := range views {
		_, duplicate := current[view.ID]
		if duplicate || view.ID == 0 || view.Version == 0 || view.Version < s.seen[view.ID] ||
			!view.Position.Valid() || view.Kind == "" || len(view.Kind) > 128 {
			return nil, errProjection
		}
		remaining -= 128 + 6*len(view.Kind)
		if remaining < 0 {
			return nil, errObserveBudget
		}
		for key, value := range view.Components {
			if key == "" || len(key) > 128 || len(value) > entity.MaxComponentBytes {
				return nil, errProjection
			}
			remaining -= 8 + 6*len(key) + base64.StdEncoding.EncodedLen(len(value))
			if remaining < 0 {
				return nil, errObserveBudget
			}
		}
		current[view.ID] = view
	}
	return current, nil
}

func reliableChanges(baseline map[foundation.EntityID]EntityState, current map[foundation.EntityID]entity.View) []ReliableChange {
	changes := make([]ReliableChange, 0)
	for id, view := range current {
		last, known := baseline[id]
		if !known || last.Kind != view.Kind || !maps.EqualFunc(last.Components, view.Components, bytes.Equal) {
			kind := interest.Update
			if !known {
				kind = interest.Enter
			}
			changes = append(changes, ReliableChange{Kind: kind, Entity: id, State: copyState(view)})
		}
	}
	for id := range baseline {
		if _, visible := current[id]; !visible {
			changes = append(changes, ReliableChange{Kind: interest.Leave, Entity: id})
		}
	}
	slices.SortFunc(changes, func(a, b ReliableChange) int { return cmp.Compare(a.Entity, b.Entity) })
	return changes
}

func copyState(view entity.View) *EntityState {
	result := &EntityState{Kind: view.Kind}
	if len(view.Components) > 0 {
		result.Components = make(map[string][]byte, len(view.Components))
		for key, value := range view.Components {
			result.Components[key] = bytes.Clone(value)
		}
	}
	return result
}

func nextBaseline(baseline map[foundation.EntityID]EntityState, current map[foundation.EntityID]entity.View, changes []ReliableChange) map[foundation.EntityID]EntityState {
	next := make(map[foundation.EntityID]EntityState, len(current))
	for id := range current {
		if previous, ok := baseline[id]; ok {
			next[id] = previous
		}
	}
	for _, change := range changes {
		if change.State != nil {
			next[change.Entity] = *change.State
		}
	}
	return next
}

func (p *pendingFrame) replayAllowed(current map[foundation.EntityID]entity.View) bool {
	for _, change := range p.frame.Changes {
		if change.State == nil {
			continue
		}
		view, exists := current[change.Entity]
		if !exists {
			return false
		}
		for key := range change.State.Components {
			if _, visible := view.Components[key]; !visible {
				return false
			}
		}
	}
	return true
}

func observationError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errObserveBudget):
		mesh.WriteError(w, http.StatusTooManyRequests, "observe_limit", "observation exceeds session limits")
	case errors.Is(err, errStreamSequence):
		mesh.WriteError(w, http.StatusConflict, "session_exhausted", "session sequence exhausted")
	default:
		mesh.WriteError(w, http.StatusServiceUnavailable, "unavailable", "observation is temporarily unavailable")
	}
}
