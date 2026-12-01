package telemetry

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestHTTPMetrics(t *testing.T) {
	telemetry, err := New("worldd", "")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /entities/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if id == "failed" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(id))
	})
	mux.HandleFunc("GET /broken", func(http.ResponseWriter, *http.Request) {
		panic("unhandled")
	})
	h := telemetry.Wrap(mux)
	paths := []struct {
		path string
		want int
	}{
		{"/entities/entity-secret?key=token-secret", http.StatusOK},
		{"/entities/other-secret", http.StatusOK},
		{"/entities/failed", http.StatusServiceUnavailable},
		{"/missing-secret?token=token-secret", http.StatusNotFound},
	}
	for _, test := range paths {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, test.path, nil))
		if w.Code != test.want {
			t.Fatalf("%s: code %d, want %d", test.path, w.Code, test.want)
		}
	}
	func() {
		defer func() {
			if recover() != "unhandled" {
				t.Error("middleware did not preserve the panic")
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/broken", nil))
	}()

	recorder := httptest.NewRecorder()
	telemetry.Metrics(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	if got := recorder.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("content type %q", got)
	}
	for _, sample := range []string{
		`dwe_http_requests_total{method="GET",route="/entities/{id}",status="2xx"} 2`,
		`dwe_http_requests_total{method="GET",route="/entities/{id}",status="5xx"} 1`,
		`dwe_http_requests_total{method="GET",route="unknown",status="4xx"} 1`,
		`dwe_http_requests_total{method="GET",route="/broken",status="5xx"} 1`,
		`dwe_http_request_duration_seconds_bucket{method="GET",route="/entities/{id}",status="2xx",le="+Inf"} 2`,
		`dwe_http_request_duration_seconds_count{method="GET",route="/entities/{id}",status="2xx"} 2`,
		"dwe_http_request_errors_total 2",
		"dwe_http_requests_active 0",
		"dwe_go_gc_cycles_total ",
		"dwe_go_cpu_user_seconds_total ",
		"dwe_go_heap_allocated_bytes_total ",
		"dwe_go_gc_pause_seconds_total ",
		"dwe_trace_spans_dropped_total 0",
	} {
		if !strings.Contains(body, sample) {
			t.Errorf("sample missing: %s", sample)
		}
	}
	if strings.Contains(body, "secret") {
		t.Error("HTTP metrics leaked dynamic URI data")
	}
}

func TestRuntimeGCCPUCounters(t *testing.T) {
	names := []string{
		"dwe_go_cpu_gc_seconds_total",
		"dwe_go_cpu_gc_pause_seconds_total",
		"dwe_go_cpu_gc_mark_idle_seconds_total",
		"dwe_go_cpu_available_seconds_total",
	}
	before := []metrics.Sample{
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/gc/pause:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/idle:cpu-seconds"},
		{Name: "/cpu/classes/total:cpu-seconds"},
	}
	after := append([]metrics.Sample(nil), before...)
	runtime.GC()
	metrics.Read(before)
	var out bytes.Buffer
	writeRuntime(&out)
	metrics.Read(after)
	exposition := out.String()
	for i, name := range names {
		if !strings.Contains(exposition, "# TYPE "+name+" counter\n") {
			t.Errorf("metric %q does not declare a counter", name)
		}
		_, sample, found := strings.Cut(exposition, "\n"+name+" ")
		value, _, _ := strings.Cut(sample, "\n")
		number, err := strconv.ParseFloat(value, 64)
		first, last := before[i].Value.Float64(), after[i].Value.Float64()
		if !found || err != nil || math.IsNaN(number) || math.IsInf(number, 0) || number < first || number > last {
			t.Errorf("%s=%q outside %s snapshot bounds [%g, %g]", name, value, before[i].Name, first, last)
		}
	}
}

func TestHTTPWriterAndActiveRequests(t *testing.T) {
	telemetry, err := New("worldd", "")
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	entered, finish := make(chan struct{}), make(chan struct{})
	wrapped := telemetry.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		close(entered)
		<-finish
	}))
	done := make(chan struct{})
	go func() {
		defer close(done)
		wrapped.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	<-entered
	active := scrape(telemetry)
	close(finish)
	<-done
	if !recorder.Flushed || !strings.Contains(active, "dwe_http_requests_active 1\n") {
		t.Fatal("response controller or in-flight gauge is incompatible")
	}
}

func TestHistogramBoundsAndCumulativeBuckets(t *testing.T) {
	telemetry, err := New("worldd", "")
	if err != nil {
		t.Fatal(err)
	}
	telemetry.metrics.observe("GET", "/count", 200, 5*time.Millisecond)
	telemetry.metrics.observe("GET", "/count", 200, 25*time.Millisecond)
	telemetry.metrics.observe("GET", "/count", 200, 6*time.Second)
	for i := 0; i < maxRequestSeries+3; i++ {
		telemetry.metrics.observe("GET", fmt.Sprintf("/route%d", i), 200, 0)
	}
	if len(telemetry.metrics.requests) != maxRequestSeries || telemetry.metrics.overflow.count != 4 {
		t.Fatal("registry series cardinality limit did not preserve overall counts")
	}
	body := scrape(telemetry)
	for upper, count := range map[string]int{"0.005": 1, "0.01": 1, "0.025": 2, "5": 2, "+Inf": 3} {
		want := fmt.Sprintf("dwe_http_request_duration_seconds_bucket{method=\"GET\",route=\"/count\",status=\"2xx\",le=\"%s\"} %d\n", upper, count)
		if !strings.Contains(body, want) {
			t.Errorf("cumulative histogram sample missing: %s", want)
		}
	}
}

func scrape(telemetry *Telemetry) string {
	recorder := httptest.NewRecorder()
	telemetry.Metrics(recorder, nil)
	return recorder.Body.String()
}

func closeTelemetry(t *testing.T, telemetry *Telemetry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := telemetry.Close(ctx); err != nil {
		t.Error(err)
	}
}
