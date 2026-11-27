package ops

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestOperationsListenerKeepsProfilesOptional(t *testing.T) {
	for _, profiling := range []bool{false, true} {
		t.Run(fmt.Sprint(profiling), func(t *testing.T) {
			server, err := Open(Config{Address: "127.0.0.1:0", Profiling: profiling},
				func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "text/plain; version=0.0.4")
					fmt.Fprintln(w, "requests_total 4")
				}, func(w io.Writer) { fmt.Fprintln(w, "world_ticks_total 9") })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := server.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			client := &http.Client{Timeout: time.Second}
			get := func(path string) (int, string) {
				t.Helper()
				response, err := client.Get("http://" + server.addr.String() + path)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				if err != nil {
					t.Fatal(err)
				}
				return response.StatusCode, string(body)
			}
			if status, body := get("/metrics"); status != 200 || !strings.Contains(body, "requests_total 4\nworld_ticks_total 9\n") {
				t.Fatalf("unexpected scrape: %d %q", status, body)
			}
			status, _ := get("/debug/pprof/")
			expected := http.StatusNotFound
			if profiling {
				expected = http.StatusOK
			}
			if status != expected {
				t.Fatalf("profiling enabled=%t, status=%d", profiling, status)
			}
		})
	}
}
