package telemetry

import (
	"context"
	"sync/atomic"
	"time"
)

// WithWorkerTracing makes this Telemetry available for Worker operations
// without starting a trace. Call it once for the Worker run context.
func (t *Telemetry) WithWorkerTracing(ctx context.Context) context.Context {
	if t == nil || t.export == nil {
		return ctx
	}
	trace := traceFromContext(ctx)
	if trace.telemetry == t {
		return ctx
	}
	trace.telemetry = t
	return context.WithValue(ctx, spanKey{}, trace)
}

// StartWorkerSpan uses the Telemetry attached to ctx, if any. Trusted HTTP
// handlers and WithWorkerTracing attach it automatically.
func StartWorkerSpan(ctx context.Context, name string) (context.Context, func(error)) {
	trace := traceFromContext(ctx)
	return trace.telemetry.startWorkerSpan(ctx, name, trace.span)
}

// StartWorkerSpan starts a root or child span for a fixed Worker operation.
// Finish may be called more than once. Errors set only the OTLP status code.
func (t *Telemetry) StartWorkerSpan(ctx context.Context, name string) (context.Context, func(error)) {
	if t == nil || t.export == nil {
		return ctx, endWorkerSpanNoop
	}
	return t.startWorkerSpan(ctx, name, traceFromContext(ctx).span)
}

func endWorkerSpanNoop(error) {}

func (t *Telemetry) startWorkerSpan(ctx context.Context, name string, parent spanContext) (context.Context, func(error)) {
	if t == nil || t.export == nil || !workerOperation(name) || (parent.valid() && !parent.sampled()) {
		return ctx, endWorkerSpanNoop
	}
	current := newSpanContext(parent)
	if !current.sampled() {
		return ctx, endWorkerSpanNoop
	}
	started := time.Now()
	var finished atomic.Bool
	return context.WithValue(ctx, spanKey{}, activeTrace{span: current, telemetry: t}), func(err error) {
		if finished.Swap(true) {
			return
		}
		span := newTraceSpan(current, parent, internalSpan, name, started, time.Now())
		span.Attributes = []attribute{}
		if err != nil {
			span.Status = &spanStatus{Code: spanStatusError}
		}
		t.export.submit(span)
	}
}

func workerOperation(name string) bool {
	switch name {
	case "world.tick", "world.tick.sample", "world.tick.motion_batch", "world.tick.entity_jobs", "world.tick.publish",
		"world.event_poll",
		"world.handoff", "world.handoff.batch", "world.handoff.reconcile":
		return true
	default:
		return false
	}
}
