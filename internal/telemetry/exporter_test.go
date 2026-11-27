package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const remoteParent = "00-1234567890abcdef1234567890abcdef-9876543210abcdef-01"

type capturedSpan struct {
	TraceID      string `json:"traceId"`
	SpanID       string `json:"spanId"`
	ParentSpanID string `json:"parentSpanId"`
	Kind         int    `json:"kind"`
	Flags        int    `json:"flags"`
	Name         string `json:"name"`
	StartTime    string `json:"startTimeUnixNano"`
	EndTime      string `json:"endTimeUnixNano"`
}

func TestOTLPTraceContextAcrossAuthenticatedServices(t *testing.T) {
	var mu sync.Mutex
	byService := make(map[string][]capturedSpan)
	instances := make(map[string]string)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" || r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected OTLP request: method=%s path=%s content=%s", r.Method, r.URL.Path, r.Header.Get("Content-Type"))
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if strings.Contains(string(body), "secret") {
			t.Error("raw request metadata leaked into an OTLP batch")
		}
		var payload struct {
			ResourceSpans []struct {
				Resource struct {
					Attributes []struct {
						Key   string `json:"key"`
						Value struct {
							String string `json:"stringValue"`
						} `json:"value"`
					} `json:"attributes"`
				} `json:"resource"`
				ScopeSpans []struct {
					Spans []capturedSpan `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Error(err)
			return
		}
		for _, resource := range payload.ResourceSpans {
			var service, instance string
			for _, attr := range resource.Resource.Attributes {
				switch attr.Key {
				case "service.name":
					service = attr.Value.String
				case "service.instance.id":
					instance = attr.Value.String
				}
			}
			if service == "" || len(instance) != 36 || instance[14] != '4' || !strings.ContainsRune("89ab", rune(instance[19])) {
				t.Error("invalid OTLP service resource")
				continue
			}
			mu.Lock()
			for name, previous := range instances {
				if (name == service) != (previous == instance) {
					t.Error("OTLP instance ID changed for a service or is shared by different instances")
				}
			}
			instances[service] = instance
			for _, scope := range resource.ScopeSpans {
				byService[service] = append(byService[service], scope.Spans...)
			}
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, "{}")
	}))
	defer collector.Close()

	entry, err := New("gatewayd", collector.URL+"/v1/traces")
	if err != nil {
		t.Fatal(err)
	}
	defer closeTelemetry(t, entry)
	peer, err := New("worldd", collector.URL+"/v1/traces")
	if err != nil {
		t.Fatal(err)
	}
	defer closeTelemetry(t, peer)

	trusted := func(r *http.Request) bool { return r.Header.Get("Authorization") == "peer-secret" }
	headers := make(chan string, 3)
	received := http.NewServeMux()
	received.HandleFunc("GET /read/{id}", func(w http.ResponseWriter, r *http.Request) {
		headers <- r.Header.Get("Traceparent")
		w.WriteHeader(http.StatusNoContent)
	})
	backend := httptest.NewServer(peer.WrapTrusted(received, trusted))
	defer backend.Close()
	client := entry.Client(backend.Client())
	front := http.NewServeMux()
	front.HandleFunc("GET /outer/{id}", func(w http.ResponseWriter, r *http.Request) {
		out, err := http.NewRequestWithContext(r.Context(), http.MethodGet, backend.URL+"/read/entity-secret?auth=query-secret", nil)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		out.Header.Set("Authorization", "peer-secret")
		out.Header.Set("Traceparent", "client-note")
		resp, err := client.Do(out)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		if out.Header.Get("Traceparent") != "client-note" {
			t.Error("instrumented transport mutated the input request")
		}
	})
	serve := entry.WrapTrusted(front, trusted)
	traceIDs := [3]spanContext{}
	for i, test := range []struct {
		parent  string
		trusted bool
	}{
		{remoteParent, true},
		{remoteParent, false},
		{strings.TrimSuffix(remoteParent, "01") + "00", true},
	} {
		r := httptest.NewRequest(http.MethodGet, "/outer/entity-secret", nil)
		r.Header.Set("Traceparent", test.parent)
		if test.trusted {
			r.Header.Set("Authorization", "peer-secret")
		}
		w := httptest.NewRecorder()
		serve.ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Fatalf("entry request failed with status %d", w.Code)
		}
		select {
		case header := <-headers:
			traceIDs[i] = parseTraceparent(header)
		case <-time.After(time.Second):
			t.Fatal("instrumented client did not reach the downstream service")
		}
	}

	parent := parseTraceparent(remoteParent)
	if traceIDs[0].trace != parent.trace || !traceIDs[0].sampled() ||
		traceIDs[1].trace == parent.trace || !traceIDs[1].sampled() ||
		traceIDs[2].trace != parent.trace || traceIDs[2].sampled() || !traceIDs[2].valid() {
		t.Fatal("trace IDs and sampling flags did not follow the trust policy")
	}

	closeTelemetry(t, entry)
	closeTelemetry(t, peer)
	mu.Lock()
	defer mu.Unlock()
	if len(byService["gatewayd"]) != 4 || len(byService["worldd"]) != 2 {
		t.Fatalf("unexpected captured spans: %+v", byService)
	}
	for i, traced := range traceIDs[:2] {
		trace, clientSpanID := fmt.Sprintf("%x", traced.trace), fmt.Sprintf("%x", traced.span)
		var root, child, remote capturedSpan
		for _, span := range byService["gatewayd"] {
			if span.TraceID != trace {
				continue
			}
			if span.Kind == serverSpan {
				root = span
			}
			if span.Kind == clientSpan {
				child = span
			}
		}
		for _, span := range byService["worldd"] {
			if span.TraceID == trace {
				remote = span
			}
		}
		if child.SpanID != clientSpanID || child.ParentSpanID != root.SpanID ||
			remote.ParentSpanID != child.SpanID || remote.Flags&parentIsRemote == 0 ||
			root.Name != "GET /outer/{id}" || remote.Name != "GET /read/{id}" {
			t.Fatalf("broken trace ancestry: root=%+v child=%+v remote=%+v", root, child, remote)
		}
		if i == 0 && root.ParentSpanID != fmt.Sprintf("%x", parent.span) || i == 1 && root.ParentSpanID != "" {
			t.Errorf("upstream parent ID had incorrect trust handling: %+v", root)
		}
		begin, startErr := strconv.ParseInt(root.StartTime, 10, 64)
		end, endErr := strconv.ParseInt(root.EndTime, 10, 64)
		if startErr != nil || endErr != nil || begin <= 0 || end < begin {
			t.Errorf("OTLP timestamps are invalid: %+v", root)
		}
	}
}

func TestExporterCapacityAndCanceledDrain(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		close(entered)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer collector.Close()
	defer close(release)

	telemetry, err := New("worldd", collector.URL+"/v1/traces")
	if err != nil {
		t.Fatal(err)
	}
	defer closeTelemetry(t, telemetry)
	var sent uint64
	enqueue := func(count int) {
		for i := 0; i < count; i++ {
			telemetry.export.submit(traceSpan{})
			sent++
		}
	}
	enqueue(traceBatchSize)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("batch wasn't exported")
	}
	enqueue(traceQueueCapacity + 25)
	if got := telemetry.export.dropped.Load(); got != 25 {
		t.Fatalf("dropped %d spans while saturated, want 25", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := telemetry.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close error = %v", err)
	}
	closeTelemetry(t, telemetry)
	stats := scrape(telemetry)
	if !strings.Contains(stats, fmt.Sprintf("dwe_trace_spans_dropped_total %d\n", sent)) ||
		!strings.Contains(stats, "dwe_trace_export_failures_total 1\n") {
		t.Fatal("failed export and queued drops were not reported")
	}
}

func TestExporterReportsPartialSuccess(t *testing.T) {
	var returned atomic.Bool
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if returned.CompareAndSwap(false, true) {
			io.WriteString(w, `{"partialSuccess":{"rejectedSpans":"1"}}`)
			return
		}
		io.WriteString(w, "{}")
	}))
	defer collector.Close()
	telemetry, err := New("worldd", collector.URL+"/v1/traces")
	if err != nil {
		t.Fatal(err)
	}
	telemetry.export.submit(traceSpan{})
	telemetry.export.submit(traceSpan{})
	closeTelemetry(t, telemetry)
	if telemetry.export.dropped.Load() != 1 || telemetry.export.exported.Load() != 1 || telemetry.export.failures.Load() != 0 {
		t.Fatal("exporter failed to account for rejected spans")
	}
}

func TestTraceparentValidation(t *testing.T) {
	for _, malformed := range []string{
		"",
		strings.Replace(remoteParent, "00-", "ff-", 1),
		strings.ToUpper(remoteParent),
		remoteParent + "-future-field",
		"00-00000000000000000000000000000000-9876543210abcdef-01",
		"00-1234567890abcdef1234567890abcdef-0000000000000000-01",
	} {
		if parseTraceparent(malformed).valid() {
			t.Errorf("accepted malformed traceparent %q", malformed)
		}
	}
	if future := "01-" + remoteParent[3:] + "-future-field"; !parseTraceparent(future).sampled() {
		t.Errorf("future traceparent rejected: %q", future)
	}
}

func TestExporterRefusesRedirects(t *testing.T) {
	var redirected atomic.Bool
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/untrusted" {
			redirected.Store(true)
			return
		}
		http.Redirect(w, r, "/untrusted", http.StatusTemporaryRedirect)
	}))
	defer collector.Close()

	telemetry, err := New("worldd", collector.URL+"/v1/traces")
	if err != nil {
		t.Fatal(err)
	}
	telemetry.export.submit(traceSpan{})
	closeTelemetry(t, telemetry)
	if redirected.Load() || telemetry.export.dropped.Load() != 1 || telemetry.export.failures.Load() != 1 {
		t.Fatal("exporter followed a redirect or failed to account for the rejected batch")
	}
}
