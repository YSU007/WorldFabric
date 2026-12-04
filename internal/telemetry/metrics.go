package telemetry

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var durationBuckets = [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}

const maxRequestSeries = 1024

type requestKey struct {
	method string
	route  string
	status string
}

type requestData struct {
	buckets [len(durationBuckets)]uint64
	count   uint64
	sum     float64
}

type registry struct {
	mu       sync.Mutex
	requests map[requestKey]requestData
	overflow requestData
	active   atomic.Int64
	errors   atomic.Uint64
}

func (m *registry) observe(method, route string, status int, duration time.Duration) {
	statusLabel := "other"
	if status >= 100 && status < 600 {
		statusLabel = string(byte('0'+status/100)) + "xx"
	}
	if status >= 500 {
		m.errors.Add(1)
	}
	key := requestKey{method: method, route: route, status: statusLabel}
	elapsed := duration.Seconds()
	bucket := sort.SearchFloat64s(durationBuckets[:], elapsed)

	m.mu.Lock()
	data, exists := m.requests[key]
	overflow := !exists && len(m.requests) >= maxRequestSeries
	if overflow {
		data = m.overflow
	}
	data.count++
	data.sum += elapsed
	if bucket < len(data.buckets) {
		data.buckets[bucket]++
	}
	if overflow {
		m.overflow = data
	} else {
		m.requests[key] = data
	}
	m.mu.Unlock()
}

type metricRow struct {
	key  requestKey
	data requestData
}

func (m *registry) rows() []metricRow {
	m.mu.Lock()
	out := make([]metricRow, 0, len(m.requests)+1)
	for key, data := range m.requests {
		out = append(out, metricRow{key, data})
	}
	if m.overflow.count != 0 {
		out = append(out, metricRow{requestKey{"OTHER", "overflow", "other"}, m.overflow})
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].key, out[j].key
		if a.route != b.route {
			return a.route < b.route
		}
		if a.method != b.method {
			return a.method < b.method
		}
		return a.status < b.status
	})
	return out
}

var labelEscaper = strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"")

// Metrics writes the Prometheus 0.0.4 exposition of HTTP, exporter and Go
// runtime data. The caller chooses where to expose and authorize the endpoint.
func (t *Telemetry) Metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	rows := t.metrics.rows()
	io.WriteString(w, "# HELP dwe_http_requests_total Completed HTTP requests.\n# TYPE dwe_http_requests_total counter\n")
	for _, row := range rows {
		fmt.Fprintf(w, "dwe_http_requests_total{%s} %d\n", labelText(row.key), row.data.count)
	}
	io.WriteString(w, "# HELP dwe_http_request_duration_seconds HTTP request duration.\n# TYPE dwe_http_request_duration_seconds histogram\n")
	for _, row := range rows {
		writeHistogram(w, row)
	}
	scalar(w, "dwe_http_requests_active", "gauge", "HTTP requests being served.", t.metrics.active.Load())
	scalar(w, "dwe_http_request_errors_total", "counter", "HTTP responses with a server error.", t.metrics.errors.Load())
	if received, sent, enabled := t.ServiceSocketBytes(); enabled {
		scalar(w, "dwe_service_socket_received_bytes_total", "counter", "Bytes read from accepted runtime service sockets.", received)
		scalar(w, "dwe_service_socket_sent_bytes_total", "counter", "Bytes written to accepted runtime service sockets.", sent)
	}
	var exported, dropped, failures uint64
	if t.export != nil {
		exported = t.export.exported.Load()
		dropped = t.export.dropped.Load()
		failures = t.export.failures.Load()
	}
	scalar(w, "dwe_trace_spans_exported_total", "counter", "Spans accepted by the OTLP collector.", exported)
	scalar(w, "dwe_trace_spans_dropped_total", "counter", "Sampled spans dropped before collector acceptance.", dropped)
	scalar(w, "dwe_trace_export_failures_total", "counter", "Failed OTLP batch export attempts.", failures)
	writeRuntime(w)
}

func labelText(k requestKey) string {
	return fmt.Sprintf("method=%q,route=\"%s\",status=%q", k.method, labelEscaper.Replace(k.route), k.status)
}

func writeHistogram(w io.Writer, row metricRow) {
	labels := labelText(row.key)
	var cumulative uint64
	for i, upper := range durationBuckets {
		cumulative += row.data.buckets[i]
		fmt.Fprintf(w, "dwe_http_request_duration_seconds_bucket{%s,le=\"%g\"} %d\n", labels, upper, cumulative)
	}
	fmt.Fprintf(w, "dwe_http_request_duration_seconds_bucket{%s,le=\"+Inf\"} %d\n", labels, row.data.count)
	fmt.Fprintf(w, "dwe_http_request_duration_seconds_count{%s} %d\n", labels, row.data.count)
	fmt.Fprintf(w, "dwe_http_request_duration_seconds_sum{%s} %g\n", labels, row.data.sum)
}

func scalar(w io.Writer, name, kind, help string, value any) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, kind, name, value)
}

func writeRuntime(w io.Writer) {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/user:cpu-seconds"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/gc/pause:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/idle:cpu-seconds"},
		{Name: "/cpu/classes/total:cpu-seconds"},
	}
	metrics.Read(samples)
	var gc debug.GCStats
	debug.ReadGCStats(&gc)
	scalar(w, "dwe_go_goroutines", "gauge", "Current number of goroutines.", runtime.NumGoroutine())
	scalar(w, "dwe_go_heap_objects_bytes", "gauge", "Bytes occupied by Go heap objects.", samples[0].Value.Uint64())
	scalar(w, "dwe_go_memory_bytes", "gauge", "Bytes mapped by the Go runtime.", samples[1].Value.Uint64())
	scalar(w, "dwe_go_gc_cycles_total", "counter", "Completed Go garbage collection cycles.", samples[2].Value.Uint64())
	scalar(w, "dwe_go_cpu_user_seconds_total", "counter", "Estimated CPU seconds executing user Go code.", samples[3].Value.Float64())
	scalar(w, "dwe_go_heap_allocated_bytes_total", "counter", "Cumulative bytes allocated on the Go heap.", samples[4].Value.Uint64())
	scalar(w, "dwe_go_gc_pause_seconds_total", "counter", "Cumulative garbage collection pause seconds.", gc.PauseTotal.Seconds())
	scalar(w, "dwe_go_cpu_gc_seconds_total", "counter", "Estimated Go CPU-class seconds attributed to GC, including pauses and idle marking.", samples[5].Value.Float64())
	scalar(w, "dwe_go_cpu_gc_pause_seconds_total", "counter", "Estimated Go CPU-class seconds attributed to GC pauses, weighted by GOMAXPROCS.", samples[6].Value.Float64())
	scalar(w, "dwe_go_cpu_gc_mark_idle_seconds_total", "counter", "Estimated Go CPU-class seconds spent marking on idle processors.", samples[7].Value.Float64())
	scalar(w, "dwe_go_cpu_available_seconds_total", "counter", "Estimated available Go CPU-class seconds, including unused capacity.", samples[8].Value.Float64())
}
