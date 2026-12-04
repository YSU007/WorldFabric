package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"distributed_world_engine/internal/telemetry"
)

func BenchmarkObservationProjection(b *testing.B) {
	for _, retain := range []bool{false, true} {
		name := "metrics"
		if retain {
			name = "retained"
		}
		b.Run(name, func(b *testing.B) {
			game := &fakeGame{}
			game.setViews(view(1, 1, 1, "player"), view(2, 1, 2, "other"))
			gateway, err := New(game, Config{JoinToken: joinSecret, CaptureObservations: true})
			if err != nil {
				b.Fatal(err)
			}
			capture, err := telemetry.New("gateway-benchmark", "")
			if err != nil {
				b.Fatal(err)
			}
			if retain {
				capture.EnableManagementTraces()
			}
			handler := capture.Wrap(gateway)
			run := func(path, token, payload string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
				req.Header.Set("Authorization", "Bearer "+token)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, req)
				return response
			}
			response := run("/v1/join", joinSecret, `{"name":"player","position":{"x":1,"y":0}}`)
			var player JoinResponse
			if err := json.Unmarshal(response.Body.Bytes(), &player); err != nil || response.Code != http.StatusOK || player.Token == "" {
				b.Fatalf("benchmark join failed: %v %s", err, response.Body)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if response := run("/v1/observe", player.Token, `{"resync":true}`); response.Code != http.StatusOK {
					b.Fatalf("benchmark observation failed: %s", response.Body)
				}
			}
		})
	}
}
