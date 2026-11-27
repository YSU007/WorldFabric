package profilemesh

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestObservedCandidateFallbackKeepsRemoteTrajectoryAnchors(t *testing.T) {
	config := mesh.Config{World: "world", Space: "space", Secret: "peer", ClientToken: "client"}
	for _, test := range []struct {
		name     string
		status   int
		code     string
		fallback bool
	}{
		{name: "retained", status: http.StatusOK},
		{name: "legacy ingress", status: http.StatusNotFound, fallback: true},
		{name: "legacy replica peer", status: http.StatusNotImplemented, code: mesh.CandidateUnsupported, fallback: true},
		{name: "bounded region", status: http.StatusTooManyRequests, code: mesh.ObserverLimitCode, fallback: true},
		{name: "bounded frame", status: http.StatusServiceUnavailable, code: "response_limit", fallback: true},
		{name: "no peer credentials", status: http.StatusUnauthorized, code: "unauthorized"},
		{name: "stale request", status: http.StatusConflict, code: mesh.ObserverStaleCode},
	} {
		for _, bitmap := range []bool{false, true} {
			name := test.name + "/regions"
			if bitmap {
				name = test.name + "/chunks"
			}
			t.Run(name, func(t *testing.T) {
				point := foundation.Vec2{X: -4}
				bounds := foundation.Bounds{Min: point, Max: point}
				want := mesh.ReplicaRequest{Bounds: bounds, Regions: []foundation.Bounds{bounds}, GlobalKind: "troop"}
				if bitmap {
					var err error
					coord := foundation.GridCoord{X: -1}
					want.ChunkCoverage, err = interest.NewChunkCoverage(coord, coord, 4)
					if err != nil {
						t.Fatal(err)
					}
					if err := want.ChunkCoverage.Set(coord, coord); err != nil {
						t.Fatal(err)
					}
					want.Regions = nil
				}
				candidate := entity.View{ID: 1, Kind: "troop", Position: foundation.Vec2{X: 12}, Version: 1}
				var retained, fallback, releases atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if !mesh.Authorized(r, config.Secret) {
						t.Error("unprojected candidates did not use peer credentials")
					}
					switch r.URL.Path {
					case mesh.ObservedCandidateQueryPath:
						retained.Add(1)
						var req mesh.ObservedCandidateQuery
						if err := mesh.Decode(w, r, &req); err != nil || !req.ValidIdentity() || !reflect.DeepEqual(req.Selection(), want) {
							t.Errorf("invalid retained request: %+v, %v", req, err)
						}
						switch {
						case test.status == http.StatusOK:
							mesh.WriteJSON(w, http.StatusOK, []entity.View{candidate})
						case test.code == "":
							http.NotFound(w, r)
						default:
							mesh.WriteError(w, test.status, test.code, "fixture")
						}
					case mesh.CandidateQueryPath:
						fallback.Add(1)
						var req mesh.CandidatePageRequest
						if err := mesh.Decode(w, r, &req); err != nil || !reflect.DeepEqual(req.Selection(), want) {
							t.Errorf("fallback changed candidate selection: %+v, %v", req, err)
						}
						mesh.WriteJSON(w, http.StatusOK, []entity.View{candidate})
					case mesh.ReleaseObserverPath:
						releases.Add(1)
						mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
					default:
						t.Errorf("unexpected wire route %s", r.URL.Path)
						http.NotFound(w, r)
					}
				}))
				defer server.Close()
				runtime, err := New(config, []string{server.URL}, nil)
				if err != nil {
					t.Fatal(err)
				}
				observer := &profile.Observer{ID: strings.Repeat("a", 32), Serial: 2, Route: server.URL}
				var views []entity.View
				if bitmap {
					views, err = runtime.QueryObservedChunkCandidates(context.Background(), observer, bounds, want.ChunkCoverage, want.GlobalKind)
				} else {
					views, err = runtime.QueryObservedCandidates(context.Background(), observer, want.Regions, want.GlobalKind)
				}
				switch {
				case test.fallback:
					if err != nil || !reflect.DeepEqual(views, []entity.View{candidate}) || observer.Route != "" || fallback.Load() != 1 || releases.Load() != 1 {
						t.Fatalf("fallback lost trajectory anchor or prior release: %+v, %v, route=%q", views, err, observer.Route)
					}
				case test.status == http.StatusOK:
					if err != nil || !reflect.DeepEqual(views, []entity.View{candidate}) || observer.Route != server.URL || fallback.Load() != 0 {
						t.Fatalf("retained result lost trajectory anchor or ingress: %+v, %v, route=%q", views, err, observer.Route)
					}
				default:
					if err == nil || observer.Route != server.URL || fallback.Load() != 0 || releases.Load() != 0 {
						t.Fatalf("failed observation incorrectly degraded: %+v, %v, route=%q", views, err, observer.Route)
					}
				}
				if retained.Load() != 1 {
					t.Fatalf("expected exactly one retained request, got %d", retained.Load())
				}
			})
		}
	}
}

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
