package telemetry

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func BenchmarkServiceSocketRoundTrip(b *testing.B) {
	b.Run("baseline", func(b *testing.B) { benchServiceSocketRoundTrip(b, nil) })
	b.Run("metered", func(b *testing.B) {
		capture, err := New("benchmark", "")
		if err != nil {
			b.Fatal(err)
		}
		benchServiceSocketRoundTrip(b, capture.MonitorServiceListener)
	})
}

func benchServiceSocketRoundTrip(b *testing.B, monitor func(net.Listener) net.Listener) {
	payload := strings.Repeat("0123456789abcdef", 64)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, payload)
	}))
	if monitor != nil {
		server.Listener = monitor(server.Listener)
	}
	server.Start()
	defer server.Close()
	client := server.Client()
	b.SetBytes(int64(2 * len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := client.Post(server.URL, "text/plain", strings.NewReader(payload))
		if err != nil {
			b.Fatal(err)
		}
		_, err = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		if err != nil || res.StatusCode != http.StatusOK {
			b.Fatalf("payload exchange returned %v, HTTP %d", err, res.StatusCode)
		}
	}
}
