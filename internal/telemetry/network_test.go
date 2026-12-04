package telemetry

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServiceSocketBytes(t *testing.T) {
	const input, output = "inbound payload", "outbound payload"
	capture, err := New("service-socket-test", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, enabled := capture.ServiceSocketBytes(); enabled {
		t.Fatal("unregistered listener exposed counters")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	metered := capture.MonitorServiceListener(listener)
	client, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := metered.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	deadline := time.Now().Add(time.Second)
	for _, conn := range []net.Conn{client, server} {
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	exchange := func(sender, receiver net.Conn, payload string) {
		t.Helper()
		if _, err := io.WriteString(sender, payload); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(receiver, got); err != nil || string(got) != payload {
			t.Fatalf("expected %q, got %q and %v", payload, got, err)
		}
	}
	exchange(client, server, input)
	exchange(server, client, output)
	received, sent, enabled := capture.ServiceSocketBytes()
	if !enabled || received != uint64(len(input)) || sent != uint64(len(output)) {
		t.Fatalf("received %d, sent %d, enabled %t", received, sent, enabled)
	}
	metrics := httptest.NewRecorder()
	capture.Metrics(metrics, nil)
	for _, line := range []string{"dwe_service_socket_received_bytes_total 15", "dwe_service_socket_sent_bytes_total 16"} {
		if !strings.Contains(metrics.Body.String(), line+"\n") {
			t.Errorf("missing Prometheus counter %q", line)
		}
	}
}

func TestServiceSocketMonitoringPreservesTLSAndHTTP2(t *testing.T) {
	const payload = "HTTP/2 payload through TLS"
	capture, err := New("service-socket-tls", "")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.ProtoMajor != 2 {
			http.Error(w, "expected HTTP/2 with TLS", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, payload)
	}))
	server.EnableHTTP2 = true
	server.Listener = capture.MonitorServiceListener(server.Listener)
	server.StartTLS()
	defer server.Close()
	res, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK || string(body) != payload {
		t.Fatalf("TLS exchange returned HTTP %d, %q and %v", res.StatusCode, body, err)
	}
	received, sent, enabled := capture.ServiceSocketBytes()
	if !enabled || received == 0 || sent <= uint64(len(payload)) {
		t.Fatalf("TLS socket counters received %d sent %d enabled %t", received, sent, enabled)
	}
}
