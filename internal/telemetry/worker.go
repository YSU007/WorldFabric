package telemetry

import (
	"context"
	"sync/atomic"
	"time"
)

// WithWorkerTracing makes this Telemetry available for Worker operations
// without starting a trace. Call it once for the Worker run context.
func (t *Telemetry) WithWorkerTracing(ctx context.Context) context.Context {
	if !t.configuredTracing() {
		return ctx
	}
	trace := traceFromContext(ctx)
	if trace.telemetry == t {
		return ctx
	}
	next := &activeTrace{span: trace.span, telemetry: t, bindHTTP: trace.bindHTTP}
	next.entity.Store(trace.entity.Load())
	return context.WithValue(ctx, spanKey{}, next)
}

// StartWorkerSpan uses the Telemetry attached to ctx, if any. Trusted HTTP
// handlers and WithWorkerTracing attach it automatically.
func StartWorkerSpan(ctx context.Context, name string) (context.Context, func(error)) {
	trace := traceFromContext(ctx)
	return trace.telemetry.startWorkerSpan(ctx, name, trace.span, SpanReference{}, trace.entity.Load())
}

// StartWorkerSpan starts a root or child span for a fixed Worker operation.
// Finish may be called more than once. Errors set only the OTLP status code.
func (t *Telemetry) StartWorkerSpan(ctx context.Context, name string) (context.Context, func(error)) {
	if !t.enabledTracing() {
		return ctx, endWorkerSpanNoop
	}
	trace := traceFromContext(ctx)
	return t.startWorkerSpan(ctx, name, trace.span, SpanReference{}, trace.entity.Load())
}

// StartLinkedSpan adds a causal link without using the previous operation as
// the parent of the current request. The original span must be sampled.
func StartLinkedSpan(ctx context.Context, name string, reference SpanReference) (context.Context, func(error)) {
	if reference.link.TraceID == "" {
		return ctx, endWorkerSpanNoop
	}
	trace := traceFromContext(ctx)
	return trace.telemetry.startWorkerSpan(ctx, name, trace.span, reference, trace.entity.Load())
}

func endWorkerSpanNoop(error) {}

// StartEntityWorkerSpan starts an internal operation for a known entity. It
// leaves the enclosing span's own identity unchanged.
func StartEntityWorkerSpan(ctx context.Context, name string, entity uint64) (context.Context, func(error)) {
	trace := traceFromContext(ctx)
	return trace.telemetry.startWorkerSpan(ctx, name, trace.span, SpanReference{}, entity)
}

func (t *Telemetry) startWorkerSpan(ctx context.Context, name string, parent spanContext, reference SpanReference, entity uint64) (context.Context, func(error)) {
	if !t.enabledTracing() || !workerOperation(name) || (parent.valid() && !parent.sampled()) {
		return ctx, endWorkerSpanNoop
	}
	current := newSpanContext(parent)
	if !current.sampled() {
		return ctx, endWorkerSpanNoop
	}
	started := time.Now()
	var finished atomic.Bool
	active := &activeTrace{span: current, telemetry: t}
	active.entity.Store(entity)
	return context.WithValue(ctx, spanKey{}, active), func(err error) {
		if finished.Swap(true) {
			return
		}
		span := newTraceSpan(current, parent, internalSpan, name, started, time.Now())
		span.Attributes = []attribute{}
		span.addEntity(entity)
		if link := reference.link; link.TraceID != "" && (link.TraceID != span.TraceID || link.SpanID != span.SpanID) {
			span.Links = []SpanLink{link}
		}
		if err != nil {
			span.Status = &spanStatus{Code: spanStatusError}
		}
		t.submitTrace(span)
	}
}

func workerOperation(name string) bool {
	switch name {
	case "world.tick", "world.tick.sample", "world.tick.motion_batch", "world.tick.entity_jobs", "world.tick.publish",
		"world.event_poll", "gateway.observe.projection", "mmo.observer.configure", "gateway.debug_observer.control",
		"world.handoff", "world.handoff.batch", "world.handoff.reconcile", "authority.transaction",
		"storage.etcd.http.range", "storage.etcd.http.read_txn", "storage.etcd.http.write_txn",
		"storage.etcd.grpc.read_txn", "storage.etcd.grpc.write_txn":
		return true
	default:
		return false
	}
}
