package studio

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/coder/websocket"

	"distributed_world_engine/internal/localhttp"
	v1 "distributed_world_engine/management/v1"
)

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	if !localhttp.Trusted(r, true) {
		http.Error(w, "permission denied", http.StatusForbidden)
		return
	}
	q, err := v1.ParseQuery(r.URL.Query())
	if err != nil || q.After != 0 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	select {
	case s.streams <- struct{}{}:
		defer func() { <-s.streams }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	// The request has already passed exact scheme and Host origin checks.
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx, cancel := context.WithCancel(s.root)
	defer cancel()
	ctx = conn.CloseRead(ctx)
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return
	}
	streamID := hex.EncodeToString(id[:])
	send := func(frame v1.Frame) error {
		writeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		frame.StreamID = streamID
		data, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if len(data) > v1.MaxPayload {
			return v1.ErrBudget
		}
		return conn.Write(writeCtx, websocket.MessageText, data)
	}
	fail := func(err error) {
		failure := v1.Failure{Code: "unavailable", Message: "Management connection interrupted. Reconnecting."}
		switch {
		case errors.Is(err, v1.ErrBudget):
			failure = v1.Failure{Code: "budget_exceeded", Message: v1.ErrBudget.Error()}
		case errors.Is(err, v1.ErrUnsupported):
			failure = v1.Failure{Code: "unsupported", Message: err.Error()}
		case errors.Is(err, v1.ErrNotFound):
			failure = v1.Failure{Code: "resync", Message: "The active instance changed."}
		}
		_ = send(v1.Frame{Type: "error", Failure: &failure})
	}
	expected := r.URL.Query().Get("instance")
	if expected == "" || len(expected) > 128 {
		fail(v1.ErrNotFound)
		return
	}

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	var previous v1.Snapshot
	var sequence, eventSequence uint64
	for {
		queryCtx, done := context.WithTimeout(ctx, 2*time.Second)
		state, source := s.active()
		if source == nil || state.InstanceID != "" && state.InstanceID != expected {
			done()
			fail(v1.ErrNotFound)
			return
		}
		current, err := source.Snapshot(queryCtx, q)
		done()
		if err != nil {
			fail(err)
			return
		}
		if current.InstanceID != expected {
			fail(v1.ErrNotFound)
			return
		}
		sequence++
		frame := v1.Frame{Sequence: sequence}
		if sequence == 1 || previous.TopologyVersion != current.TopologyVersion {
			frame.Type, frame.Snapshot = "snapshot", &current
		} else {
			frame.Type, frame.Base = "delta", sequence-1
			delta := v1.Compare(previous, current, streamID, &eventSequence)
			frame.Delta = &delta
		}
		if err := send(frame); err != nil {
			if errors.Is(err, v1.ErrBudget) {
				fail(err)
			}
			return
		}
		previous = current
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
