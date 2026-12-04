package telemetry

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestManagementTraceRetention(t *testing.T) {
	telemetry, err := New("test", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, enabled := telemetry.RetainedTrace("missing"); enabled {
		t.Fatal("default telemetry began retaining traces")
	}
	telemetry.EnableManagementTraces()
	var trace, span string
	handler := telemetry.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trace, span = TraceIdentifiers(r.Context())
		BindHTTPEntity(r.Context(), ^uint64(0))
		w.WriteHeader(http.StatusAccepted)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/test", nil))
	result, enabled := telemetry.RetainedTrace(trace)
	if !enabled || trace == "" || span == "" || len(result.Spans) != 1 ||
		result.Spans[0].ID != span || result.Spans[0].HTTPStatus != http.StatusAccepted ||
		result.Spans[0].EntityID != ^uint64(0) {
		t.Fatalf("local recorder detached from instrumentation: %+v", result)
	}
	for range retainedSpanCapacity {
		telemetry.submitTrace(traceSpan{TraceID: "new", SpanID: "same"})
	}
	result, _ = telemetry.RetainedTrace(trace)
	if len(result.Spans) != 0 || result.Overwritten != 1 || result.Expired {
		t.Fatalf("expired bounded trace was still accessible: %+v", result)
	}
	result, _ = telemetry.RetainedTrace("new")
	if len(result.Spans) != traceLookupLimit || !result.Truncated {
		t.Fatalf("lookup did not remain bounded: %+v", result)
	}
	buffer := telemetry.retained.Load()
	buffer.mu.Lock()
	buffer.publish(traceSpan{})
	for i := range buffer.spans {
		buffer.spans[i].at = time.Now().Add(-2 * traceRetention)
	}
	buffer.mu.Unlock()
	result, _ = telemetry.RetainedTrace("new")
	if result.Dropped != 1 || result.Oldest != nil || len(result.Spans) != 0 || !result.Expired {
		t.Fatalf("contention loss or expiry was not observable: %+v", result)
	}
	telemetry.submitTrace(traceSpan{TraceID: "new", SpanID: "current"})
	result, _ = telemetry.RetainedTrace("new")
	if !result.Expired || result.Oldest == nil || len(result.Spans) != 1 || result.Spans[0].ID != "current" {
		t.Fatalf("mixed-age trace did not preserve only recent spans: %+v", result)
	}
	unknown, _ := telemetry.RetainedTrace("never observed")
	if unknown.Expired || len(unknown.Spans) != 0 {
		t.Fatalf("a missing ID was incorrectly classified as expired: %+v", unknown)
	}
}
