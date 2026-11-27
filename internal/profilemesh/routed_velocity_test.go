package profilemesh

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestGuardedVelocityUsesConfiguredIngressForUnlistedOwner(t *testing.T) {
	const id foundation.EntityID = 19
	const operationID = "original-guarded-operation"
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 3}}
	condition := entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true}
	for _, mode := range []string{"accepted", "old-ingress", "old-owner", "ambiguous", "entity-not-found", "redirect"} {
		t.Run(mode, func(t *testing.T) {
			var outsideCalls, routeCalls, claims atomic.Int32
			outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				outsideCalls.Add(1)
				mesh.WriteJSON(w, http.StatusOK, mesh.Authority{Entity: id})
			}))
			defer outside.Close()
			ingress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !mesh.Authorized(r, "peer") {
					t.Error("guarded route did not use the trusted transport credential")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch r.URL.Path {
				case mesh.ProfileEntityPath:
					claims.Add(1)
					w.Header().Set(mesh.OwnerEndpointHintHeader, outside.URL)
					mesh.WriteJSON(w, http.StatusOK, entity.View{ID: id, Kind: "player", Version: 1})
				case mesh.RoutedGuardedVelocityPath:
					routeCalls.Add(1)
					var request mesh.GuardedVelocityRequest
					if err := mesh.Decode(w, r, &request); err != nil || request.ID != operationID ||
						!reflect.DeepEqual(request.Command, command) || request.Condition != condition {
						t.Errorf("relay changed the guarded command: %+v, %v", request, err)
					}
					switch mode {
					case "accepted":
						mesh.WriteJSON(w, http.StatusOK, mesh.Authority{Entity: id, Endpoint: outside.URL})
					case "old-ingress":
						http.NotFound(w, r)
					case "old-owner":
						mesh.WriteError(w, http.StatusNotImplemented, mesh.GuardedVelocityUnsupported, "owner has no guarded route")
					case "ambiguous":
						mesh.WriteError(w, http.StatusServiceUnavailable, "unavailable", "commit outcome unknown")
					case "entity-not-found":
						mesh.WriteError(w, http.StatusNotFound, "entity_not_found", "entity gone")
					case "redirect":
						http.Redirect(w, r, outside.URL, http.StatusTemporaryRedirect)
					}
				default:
					t.Errorf("client sent an unexpected request to %s", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer ingress.Close()
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "client"}, []string{ingress.URL}, ingress.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			handled, err := runtime.ApplyGuardedVelocity(ctx, operationID, command, condition)
			switch mode {
			case "accepted":
				if !handled || err != nil {
					t.Fatalf("trusted ingress failed to route: handled=%t err=%v", handled, err)
				}
			case "old-ingress", "old-owner":
				if handled || err != nil {
					t.Fatalf("confirmed old deployment did not support compatibility: handled=%t err=%v", handled, err)
				}
			case "ambiguous", "redirect":
				if !handled || err == nil {
					t.Fatalf("unproven write result enabled an ordinary retry: handled=%t err=%v", handled, err)
				}
			case "entity-not-found":
				if !handled || !errors.Is(err, entity.ErrNotFound) {
					t.Fatalf("missing entity was mistaken for a missing endpoint: handled=%t err=%v", handled, err)
				}
			}
			if claims.Load() != 1 || routeCalls.Load() != 1 || outsideCalls.Load() != 0 {
				t.Fatalf("nonconfigured route attempts: lookup=%d relay=%d advertised=%d", claims.Load(), routeCalls.Load(), outsideCalls.Load())
			}
			if mode == "old-ingress" {
				handled, err = runtime.ApplyGuardedVelocity(ctx, operationID, command, condition)
				if handled || err != nil || routeCalls.Load() != 1 {
					t.Fatal("legacy ingress suppression did not preserve the fallback path")
				}
			}
		})
	}
}
