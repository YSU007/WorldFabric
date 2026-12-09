package studio

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
)

// Production viewport reads share the upstream credential. Pace both opening
// and sampling so background streams leave room in its 24 req/s budget for
// interactive reads. Each connection has at most eight admitted streams.
const productionStreamSpacing = 100 * time.Millisecond

type productionStreamPacer struct {
	gate    chan struct{}
	next    time.Time
	backoff atomic.Pointer[time.Time]
}

func (p *productionStreamPacer) wait(ctx context.Context) error {
	select {
	case p.gate <- struct{}{}:
		defer func() { <-p.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		next := p.next
		if quiet := p.backoff.Load(); quiet != nil && quiet.After(next) {
			next = *quiet
		}
		delay := time.Until(next)
		if delay <= 0 {
			break
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.next = time.Now().Add(productionStreamSpacing)
	return nil
}

// read retries one throttled read inside the caller's deadline. Other
// background streams share the same backoff after an upstream 429.
func (p *productionStreamPacer) read(ctx context.Context, attempt func(context.Context) error) error {
	if p == nil {
		return attempt(ctx)
	}
	for i := 0; i < 2; i++ {
		if err := p.wait(ctx); err != nil {
			return err
		}
		err := attempt(ctx)
		if !errors.Is(err, v1.ErrRateLimited) {
			return err
		}
		quiet := time.Now().Add(time.Second)
		for {
			last := p.backoff.Load()
			if last != nil && !quiet.After(*last) || p.backoff.CompareAndSwap(last, &quiet) {
				break
			}
		}
	}
	return v1.ErrRateLimited
}

func (s *Server) readWideViewport(ctx context.Context, source v1.WideViewportInspector, q v1.Query) (v1.Snapshot, error) {
	select {
	case s.wideReads <- struct{}{}:
		defer func() { <-s.wideReads }()
		return source.WideViewport(ctx, q)
	case <-ctx.Done():
		return v1.Snapshot{}, ctx.Err()
	}
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	trusted := localhttp.Trusted(r, true)
	if s.productionConnection != "" {
		trusted = r.TLS != nil && r.Header.Get("Origin") != "" && managementhttp.SameOrigin(r)
	}
	if !trusted {
		http.Error(w, "permission denied", http.StatusForbidden)
		return
	}
	values := r.URL.Query()
	expanded, wide := values.Get("expanded") == "1", values.Get("wide") == "1"
	compact := values.Get("motion") == "1"
	parse, maxPayload := v1.ParseQuery, v1.MaxPayload
	switch {
	case expanded:
		parse = v1.ParseViewportQuery
	case wide:
		parse, maxPayload = v1.ParseWideViewportQuery, v1.MaxWidePayload
	}
	q, err := parse(values)
	if err != nil || q.After != 0 || expanded && wide ||
		values.Has("expanded") && (!expanded || len(values["expanded"]) != 1) ||
		values.Has("wide") && (!wide || len(values["wide"]) != 1) ||
		values.Has("motion") && (!wide || !compact || len(values["motion"]) != 1) {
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
	var productionSource v1.Backend
	if pacer := s.productionSampling; pacer != nil {
		ctx, done := context.WithTimeout(r.Context(), 2*time.Second)
		err = pacer.read(ctx, func(ctx context.Context) error {
			var err error
			productionSource, err = s.selected(r.WithContext(ctx))
			return err
		})
		done()
		if err != nil {
			v1.WriteError(w, err)
			return
		}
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
	traffic := &s.telemetry.traffic
	meterScope := trafficScope{instance: values.Get("instance"), world: q.World, space: q.Space}
	var meter *trafficStream
	defer func() { traffic.close(meterScope, meter) }()
	send := func(frame v1.Frame) error {
		writeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		frame.StreamID = streamID
		data, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if len(data) > maxPayload {
			return v1.ErrBudget
		}
		if err := conn.Write(writeCtx, websocket.MessageText, data); err != nil {
			return err
		}
		if frame.Type != "error" {
			if meter == nil {
				meter = traffic.open(meterScope, false)
			}
			if meter != nil {
				meter.bytes.Add(uint64(len(data)))
			}
		}
		return nil
	}
	fail := func(err error) {
		failure := v1.Failure{Code: "unavailable", Message: "Management connection interrupted. Reconnecting."}
		switch {
		case errors.Is(err, v1.ErrBudget):
			failure = v1.Failure{Code: "budget_exceeded", Message: v1.ErrBudget.Error()}
		case errors.Is(err, v1.ErrUnsupported):
			failure = v1.Failure{Code: "unsupported", Message: err.Error()}
		case errors.Is(err, v1.ErrRateLimited):
			failure = v1.Failure{Code: "rate_limited", Message: err.Error()}
		case errors.Is(err, v1.ErrNotFound):
			failure = v1.Failure{Code: "resync", Message: "The active instance changed."}
		}
		_ = send(v1.Frame{Type: "error", Failure: &failure})
	}
	expected := values.Get("instance")
	if expected == "" || len(expected) > 128 {
		fail(v1.ErrNotFound)
		return
	}
	if wide {
		_, source := s.active()
		if productionSource != nil {
			source = productionSource
		}
		if source == nil {
			fail(v1.ErrNotFound)
			return
		}
		start, done := context.WithTimeout(ctx, 2*time.Second)
		var caps v1.Capabilities
		err := s.productionSampling.read(start, func(ctx context.Context) error {
			var err error
			caps, err = source.Capabilities(ctx)
			return err
		})
		done()
		if err != nil {
			fail(err)
			return
		}
		if caps.InstanceID != expected {
			fail(v1.ErrNotFound)
			return
		}
		if !slices.Contains(caps.Queries, v1.WideViewportQuery) {
			fail(v1.ErrUnsupported)
			return
		}
	}

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	var previous v1.Snapshot
	var sequence, eventSequence uint64
	for {
		queryCtx, done := context.WithTimeout(ctx, 2*time.Second)
		state, source := s.active()
		if productionSource != nil {
			source = productionSource
		}
		if source == nil || state.InstanceID != "" && state.InstanceID != expected {
			done()
			fail(v1.ErrNotFound)
			return
		}
		read := source.Snapshot
		switch {
		case wide:
			viewport, ok := source.(v1.WideViewportInspector)
			if !ok {
				done()
				fail(v1.ErrUnsupported)
				return
			}
			read = func(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
				return s.readWideViewport(ctx, viewport, q)
			}
		case expanded:
			viewport, ok := source.(v1.ViewportInspector)
			if !ok {
				done()
				fail(v1.ErrUnsupported)
				return
			}
			read = viewport.Viewport
		}
		var current v1.Snapshot
		err := s.productionSampling.read(queryCtx, func(ctx context.Context) error {
			var err error
			current, err = read(ctx, q)
			if err != nil && errors.Is(ctx.Err(), context.Canceled) {
				traffic.cancelledRead(meterScope, false)
			}
			return err
		})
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
			var delta v1.Delta
			switch {
			case compact:
				delta = v1.CompareWithMotion(previous, current, streamID, &eventSequence, 1024)
			case wide:
				delta = v1.CompareWithEventLimit(previous, current, streamID, &eventSequence, 1024)
			default:
				delta = v1.Compare(previous, current, streamID, &eventSequence)
			}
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
