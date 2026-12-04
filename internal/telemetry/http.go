// Package telemetry instruments HTTP services, internal HTTP clients, and Worker operations.
package telemetry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// Telemetry is a process-local metrics registry with an optional trace exporter.
type Telemetry struct {
	metrics        registry
	serviceSockets serviceSocketMetrics
	export         *exporter
	retained       atomic.Pointer[traceBuffer]
}

// New configures telemetry for service. A nonempty traceEndpoint is the full
// OTLP/HTTP export URL, including its path. Local management retention is optional.
func New(service, traceEndpoint string) (*Telemetry, error) {
	t := &Telemetry{metrics: registry{requests: make(map[requestKey]requestData)}}
	if traceEndpoint != "" {
		collector, err := newExporter(service, traceEndpoint)
		if err != nil {
			return nil, err
		}
		t.export = collector
	}
	return t, nil
}

// Wrap records incoming requests without accepting an external trace context.
func (t *Telemetry) Wrap(next http.Handler) http.Handler {
	return t.WrapTrusted(next, nil)
}

// WrapTrusted accepts a traceparent only from requests approved by trust.
// The predicate should use the same authentication policy as the peer handler.
func (t *Telemetry) WrapTrusted(next http.Handler, trust func(*http.Request) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		t.metrics.active.Add(1)
		method := methodLabel(r.Method)
		var span spanContext
		var parent spanContext
		var active *activeTrace
		if t.enabledTracing() {
			if values := r.Header.Values("Traceparent"); len(values) == 1 && trust != nil && trust(r) {
				parent = parseTraceparent(values[0])
			}
			span = newSpanContext(parent)
			active = &activeTrace{span: span, telemetry: t, bindHTTP: span.sampled()}
			r = r.WithContext(context.WithValue(r.Context(), spanKey{}, active))
		}

		writer := &responseWriter{ResponseWriter: w}
		completed := false
		defer func() {
			t.metrics.active.Add(-1)
			status := writer.status
			if status == 0 {
				status = http.StatusOK
			}
			if !completed {
				status = http.StatusInternalServerError
			}
			route := routeLabel(r.Pattern)
			end := time.Now()
			t.metrics.observe(method, route, status, end.Sub(start))
			if span.sampled() {
				observed := httpSpan(span, parent, serverSpan, method, route, status, start, end)
				observed.addEntity(active.entity.Load())
				t.submitTrace(observed)
			}
		}()
		next.ServeHTTP(writer, r)
		completed = true
	})
}

// Client shallow-clones client while preserving its timeouts, proxy settings,
// cookie jar and redirect policy. Pass only clients for trusted destinations.
func (t *Telemetry) Client(client *http.Client) *http.Client {
	if client == nil {
		client = http.DefaultClient
	}
	clone := *client
	if t.configuredTracing() {
		transport := clone.Transport
		if transport == nil {
			transport = http.DefaultTransport
		}
		clone.Transport = &tracedTransport{base: transport, telemetry: t}
	}
	return &clone
}

// BaseHTTPTransport removes this package's tracing wrapper, preserving any
// other transport policy.
func BaseHTTPTransport(transport http.RoundTripper) http.RoundTripper {
	if traced, ok := transport.(*tracedTransport); ok {
		return traced.base
	}
	return transport
}

// Close drains the exporter until ctx expires. If the deadline expires, the
// in-flight export is canceled and its remaining spans are discarded.
func (t *Telemetry) Close(ctx context.Context) error {
	if t.export == nil {
		return nil
	}
	return t.export.close(ctx)
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *responseWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err == nil && w.status == 0 {
		w.status = http.StatusOK
	}
	return err
}

func (w *responseWriter) WriteHeader(status int) {
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func methodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	default:
		return "OTHER"
	}
}

func routeLabel(pattern string) string {
	// ServeMux.Pattern may include a method or a configured host prefix.
	// Never fall back to the request URI as it can contain IDs and secrets.
	if _, suffix, ok := strings.Cut(pattern, " "); ok {
		pattern = suffix
	}
	pathStart := strings.IndexByte(pattern, '/')
	if pathStart < 0 || len(pattern)-pathStart > 128 {
		return "unknown"
	}
	return pattern[pathStart:]
}

type tracedTransport struct {
	base      http.RoundTripper
	telemetry *Telemetry
}

func (t *tracedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()
	active := traceFromContext(req.Context())
	parent := active.span
	span := newSpanContext(parent)
	out := req.Clone(req.Context())
	if out.Header == nil {
		out.Header = make(http.Header)
	}
	out.Header.Del("Traceparent")
	if span.valid() {
		out.Header.Set("Traceparent", span.traceparent())
	}
	out.Header.Del("Tracestate")
	resp, err := t.base.RoundTrip(out)
	if span.sampled() {
		status := 0
		if err == nil && resp != nil {
			status = resp.StatusCode
		}
		observed := httpSpan(span, parent, clientSpan, methodLabel(req.Method), "", status, start, time.Now())
		observed.addEntity(active.entity.Load())
		if err != nil {
			observed.Attributes = append(observed.Attributes, stringAttribute("error.type", transportErrorClass(err)))
		}
		t.telemetry.submitTrace(observed)
	}
	return resp, err
}

func transportErrorClass(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout()) {
		return "timeout"
	}
	return "transport_error"
}

func (t *tracedTransport) CloseIdleConnections() {
	if transport, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}
}
