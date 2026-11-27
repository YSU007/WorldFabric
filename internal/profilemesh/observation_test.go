package profilemesh

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestObservedQueryUsesAnonymousPathOnlyForExplicitDegradation(t *testing.T) {
	config := mesh.Config{World: "world", Space: "space", Secret: "peer", ClientToken: "client"}
	region, err := interest.Circle(foundation.Vec2{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		newStatus int
		code      string
		fallback  bool
	}{
		{name: "old ingress", newStatus: http.StatusNotFound, fallback: true},
		{name: "bounded capacity", newStatus: http.StatusTooManyRequests, code: mesh.ObserverLimitCode, fallback: true},
		{name: "large result", newStatus: http.StatusServiceUnavailable, code: "response_limit", fallback: true},
		{name: "peer credentials", newStatus: http.StatusUnauthorized, code: "unauthorized"},
		{name: "not a missing route", newStatus: http.StatusNotFound, code: "entity_not_found"},
		{name: "stale observation", newStatus: http.StatusConflict, code: mesh.ObserverStaleCode},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var oldCalls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case mesh.ObservedQueryPath:
					if !mesh.Authorized(r, config.Secret) {
						t.Error("regional observation did not use peer authentication")
					}
					if test.code == "" {
						http.NotFound(w, r)
					} else {
						mesh.WriteError(w, test.newStatus, test.code, "fixture")
					}
				case "/v1/query":
					oldCalls.Add(1)
					if !mesh.Authorized(r, config.ClientToken) {
						t.Error("legacy query did not use the client credential")
					}
					mesh.WriteJSON(w, http.StatusOK, []entity.View{
						{ID: 1, Version: 1, Position: foundation.Vec2{X: 1}},
						{ID: 2, Version: 1, Position: foundation.Vec2{X: 2, Y: 2}},
					})
				default:
					t.Errorf("unexpected wire path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			runtime, err := New(config, []string{server.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			obs := &profile.Observer{ID: strings.Repeat("1", 32), Serial: 1}
			views, err := runtime.QueryObserved(context.Background(), obs, region)
			if test.fallback {
				if err != nil || len(views) != 1 || views[0].ID != 1 || obs.Route != "" || oldCalls.Load() != 1 {
					t.Fatalf("legacy anonymous query was missing or lost exact visibility: views=%v err=%v calls=%d",
						views, err, oldCalls.Load())
				}
			} else if err == nil || oldCalls.Load() != 0 {
				t.Fatalf("unexpected downgrade: views=%v error=%v old calls=%d", views, err, oldCalls.Load())
			}
		})
	}
}
