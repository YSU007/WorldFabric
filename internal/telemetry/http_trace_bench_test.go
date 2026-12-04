package telemetry

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func BenchmarkTraceHTTPLocalRetention(b *testing.B) {
	for _, entry := range []struct {
		name    string
		enabled bool
	}{{"disabled", false}, {"retained", true}} {
		b.Run(entry.name, func(b *testing.B) {
			capture, err := New("trace-benchmark", "")
			if err != nil {
				b.Fatal(err)
			}
			if entry.enabled {
				capture.EnableManagementTraces()
			}
			request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/healthz", nil)
			recorder := httptest.NewRecorder()
			handler := capture.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				handler.ServeHTTP(recorder, request)
			}
		})
	}
}
