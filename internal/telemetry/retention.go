package telemetry

import (
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	retainedSpanCapacity = 4096
	traceLookupLimit     = 128
	traceRetention       = 5 * time.Minute
)

type retainedTraceSpan struct {
	span traceSpan
	at   time.Time
}

type TraceCaptureWindow struct {
	StartedAt time.Time
	EndsAt    time.Time
}

type traceBuffer struct {
	windowed bool
	window   atomic.Pointer[TraceCaptureWindow]
	mu       sync.Mutex
	spans    [retainedSpanCapacity]retainedTraceSpan
	head     uint64
	dropped  atomic.Uint64
}

// CapturedSpan is a safe diagnostic view of a span from existing OTLP
// instrumentation. Arbitrary attributes and request data are excluded.
type CapturedSpan struct {
	ID             string
	ParentID       string
	Name           string
	EntityID       uint64
	Kind           uint8
	StartTimeNS    int64
	EndTimeNS      int64
	HTTPStatus     int
	TransportError string
	Error          bool
	Links          []SpanLink
}

type TraceCapture struct {
	Spans       []CapturedSpan
	Dropped     uint64
	Overwritten uint64
	Retention   time.Duration
	Oldest      *time.Time
	Truncated   bool
	Expired     bool
	CollectedAt time.Time
}

// EnableManagementTraces retains bounded local diagnostics without requiring
// an external exporter. Enable at startup before configuring HTTP clients.
func (t *Telemetry) EnableManagementTraces() {
	if t.retained.Load() == nil {
		t.retained.CompareAndSwap(nil, new(traceBuffer))
	}
}

// EnableWindowedManagementTraces configures local retention with an initially
// closed capture window. Configure it before wrapping the Worker and clients.
func (t *Telemetry) EnableWindowedManagementTraces() {
	t.retained.CompareAndSwap(nil, &traceBuffer{windowed: true})
}

func (t *Telemetry) WindowedManagementTracesEnabled() bool {
	if t == nil {
		return false
	}
	retained := t.retained.Load()
	return retained != nil && retained.windowed
}

// OpenTraceCaptureWindow admits a single future local capture interval. The
// control layer supplies request receipts and a bounded duration.
func (t *Telemetry) OpenTraceCaptureWindow(now time.Time, duration time.Duration) (TraceCaptureWindow, bool) {
	if !t.WindowedManagementTracesEnabled() || duration <= 0 {
		return TraceCaptureWindow{}, false
	}
	retained := t.retained.Load()
	current := retained.window.Load()
	if current != nil && now.Before(current.EndsAt) {
		return TraceCaptureWindow{}, false
	}
	window := TraceCaptureWindow{StartedAt: now, EndsAt: now.Add(duration)}
	return window, retained.window.CompareAndSwap(current, &window)
}

func (t *Telemetry) ManagementTracesEnabled() bool {
	return t != nil && t.retained.Load() != nil
}

func (t *Telemetry) configuredTracing() bool {
	return t != nil && (t.export != nil || t.ManagementTracesEnabled())
}

func (t *Telemetry) enabledTracing() bool {
	if t == nil {
		return false
	}
	if t.export != nil {
		return true
	}
	retained := t.retained.Load()
	if retained == nil || !retained.windowed {
		return retained != nil
	}
	window := retained.window.Load()
	return window != nil && time.Now().Before(window.EndsAt)
}

func (t *Telemetry) submitTrace(span traceSpan) {
	if t.export != nil {
		t.export.submit(span)
	}
	if retained := t.retained.Load(); retained != nil {
		retained.publish(span)
	}
}

func (b *traceBuffer) publish(span traceSpan) {
	if b.windowed {
		window := b.window.Load()
		if window == nil || span.StartTime < window.StartedAt.UnixNano() || span.EndTime > window.EndsAt.UnixNano() {
			return
		}
	}
	if !b.mu.TryLock() {
		b.dropped.Add(1)
		return
	}
	b.spans[b.head%retainedSpanCapacity] = retainedTraceSpan{span: span, at: time.Now()}
	b.head++
	b.mu.Unlock()
}

func (t *Telemetry) RetainedTrace(id string) (TraceCapture, bool) {
	if !t.ManagementTracesEnabled() {
		return TraceCapture{}, false
	}
	b := t.retained.Load()
	var captured []traceSpan
	var oldest time.Time
	b.mu.Lock()
	now := time.Now()
	out := TraceCapture{Retention: traceRetention, CollectedAt: now.UTC(), Dropped: b.dropped.Load()}
	cutoff := now.Add(-traceRetention)
	if b.head > retainedSpanCapacity {
		out.Overwritten = b.head - retainedSpanCapacity
	}
	for seq := b.head; seq > out.Overwritten; seq-- {
		row := b.spans[(seq-1)%retainedSpanCapacity]
		if row.at.Before(cutoff) {
			// Only witness the requested ID outside the capture window. Expired spans are never returned.
			if row.span.TraceID == id {
				out.Expired = true
				break
			}
			continue
		}
		oldest = row.at
		if row.span.TraceID != id {
			continue
		}
		if len(captured) < traceLookupLimit {
			captured = append(captured, row.span)
		} else {
			out.Truncated = true
		}
	}
	b.mu.Unlock()
	if !oldest.IsZero() {
		value := oldest.UTC()
		out.Oldest = &value
	}

	out.Spans = make([]CapturedSpan, 0, len(captured))
	for _, span := range captured {
		item := CapturedSpan{ID: span.SpanID, ParentID: span.ParentSpanID, Name: span.Name, Kind: span.Kind,
			StartTimeNS: span.StartTime, EndTimeNS: span.EndTime, Error: span.Status != nil && span.Status.Code == spanStatusError,
			Links: slices.Clone(span.Links)}
		for _, field := range span.Attributes {
			switch field.Key {
			case entityAttribute:
				item.EntityID, _ = strconv.ParseUint(field.Value.String, 10, 64)
			case "http.response.status_code":
				item.HTTPStatus = field.Value.Int
			case "error.type":
				switch field.Value.String {
				case "timeout", "canceled", "transport_error":
					item.TransportError = field.Value.String
				}
			}
		}
		out.Spans = append(out.Spans, item)
	}
	return out, true
}
