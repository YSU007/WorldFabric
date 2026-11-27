package meshnode

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

type guardedVelocityRelayTransport func(*http.Request) (*http.Response, error)

func (f guardedVelocityRelayTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestGuardedVelocityRelayPreservesCommandAfterLostPeerAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	_, player, fixture := durableMMOInputFixture(t, ctx, kv, false)
	ingress, owner := fixture.nodes[0], fixture.nodes[1]
	gateway := ingress.http
	before := readTickMover(t, owner, player)
	request := guardedVelocityRelayCommand(player)
	requireGuardedRelayStatus(t, mesh.Call(ctx, gateway, ingress.member.Endpoint, mesh.RoutedGuardedVelocityPath,
		ingress.config.ClientToken, request, nil), http.StatusUnauthorized, "unauthorized")
	requireGuardedRelayStatus(t, mesh.Call(ctx, gateway, ingress.member.Endpoint, mesh.GuardedVelocityPath,
		ingress.config.Secret, request, nil), http.StatusConflict, mesh.GuardedVelocityNotOwner)
	kv.assertCalls(t, 0, 1, 0)

	peer := *gateway
	var peerCalls atomic.Int32
	var loseAck atomic.Bool
	loseAck.Store(true)
	peer.Transport = guardedVelocityRelayTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != mesh.GuardedVelocityPath || r.URL.String() != owner.member.Endpoint+mesh.GuardedVelocityPath {
			t.Errorf("relay selected unexpected peer request %s", r.URL)
		}
		peerCalls.Add(1)
		response, err := gateway.Transport.RoundTrip(r)
		if err == nil && response.StatusCode == http.StatusOK && loseAck.CompareAndSwap(true, false) {
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return response, err
	})
	ingress.http = &peer
	call := func(result *mesh.Authority) error {
		return mesh.Call(ctx, gateway, ingress.member.Endpoint, mesh.RoutedGuardedVelocityPath,
			ingress.config.Secret, request, result)
	}
	requireGuardedRelayStatus(t, call(new(mesh.Authority)), http.StatusServiceUnavailable, "unavailable")
	if attempts := peerCalls.Load(); attempts != 1 {
		t.Fatalf("relay attempted the peer %d times after losing its reply", attempts)
	}
	kv.assertCalls(t, 0, 1, 1)
	stored := readTickMover(t, owner, player)
	key, err := operationKey("command:", request.ID, request.Command)
	if err != nil {
		t.Fatal(err)
	}
	if found, err := owner.store.LookupReceipt(ctx, player, *key); !found || err != nil ||
		stored.State.Version != before.State.Version+1 || stored.State.Velocity != request.Command.Vector ||
		stored.Authority != before.Authority || stored.Fencing != before.Fencing {
		t.Fatalf("remote guarded command was not committed once: record=%+v receipt=%t err=%v", stored, found, err)
	}
	var result mesh.Authority
	if err := call(&result); err != nil || result != stored.Authority {
		t.Fatalf("caller retry using original ID did not replay: %+v, %v", result, err)
	}
	kv.assertCalls(t, 0, 1, 0)
	state, err := entity.Restore(stored.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Kind: entity.SetComponent, Target: player, Key: mmo.HealthKey,
		Component: entity.Component{Public: true, Data: []byte("0")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.store.Commit(ctx, owner.identity(), stored, authority.Update{State: state.Snapshot()}); err != nil {
		t.Fatal(err)
	}
	requireGuardedRelayStatus(t, call(new(mesh.Authority)), http.StatusConflict, mesh.ZeroPublicUintCode)
	kv.assertCalls(t, 0, 1, 0)

	stop := request
	stop.ID = "guarded-local-stop"
	stop.Command.Vector = foundation.Vec2{}
	stop.Condition.NonZero = false
	calls := fixture.peerRequests.Load()
	err = mesh.Call(ctx, gateway, owner.member.Endpoint, mesh.RoutedGuardedVelocityPath,
		owner.config.Secret, stop, &result)
	if err != nil || result != stored.Authority || fixture.peerRequests.Load() != calls+1 {
		t.Fatalf("local owner did not apply the stop directly: %+v, %v", result, err)
	}
	kv.assertCalls(t, 0, 1, 1)
}

func TestGuardedVelocityRelayLimitsUnsupportedAndDoesNotRedirect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, player, fixture := durableMMOInputFixture(t, ctx, authoritykv.NewMemory(), false)
	ingress := fixture.nodes[0]
	gateway := ingress.http
	request := guardedVelocityRelayCommand(player)
	oldMux := http.NewServeMux()
	oldMethod := http.NewServeMux()
	oldMethod.Handle("GET "+mesh.GuardedVelocityPath, http.NotFoundHandler())
	respond := func(status int, code string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mesh.WriteError(w, status, code, "peer fixture")
		})
	}
	for _, tc := range []struct {
		name     string
		handler  http.Handler
		wantCode string
		wantHTTP int
	}{
		{"missing-route", oldMux, mesh.GuardedVelocityUnsupported, http.StatusNotImplemented},
		{"missing-method", oldMethod, mesh.GuardedVelocityUnsupported, http.StatusNotImplemented},
		{"missing-entity", respond(http.StatusNotFound, "entity_not_found"), "entity_not_found", http.StatusNotFound},
		{"unclassified-404", respond(http.StatusNotFound, "http_error"), "unavailable", http.StatusServiceUnavailable},
		{"migrating", respond(http.StatusConflict, "authority_migrating"), "authority_migrating", http.StatusConflict},
		{"stale-route", respond(http.StatusConflict, mesh.GuardedVelocityNotOwner), mesh.GuardedVelocityNotOwner, http.StatusConflict},
		{"upstream-unsupported", respond(http.StatusNotImplemented, "different_feature"), "unavailable", http.StatusServiceUnavailable},
		{"redirect", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://redirect.invalid/private", http.StatusTemporaryRedirect)
		}), "unavailable", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := *gateway
			peer.CheckRedirect = nil // The relay must override an injected redirect-following client.
			var attempts atomic.Int32
			peer.Transport = guardedVelocityRelayTransport(func(r *http.Request) (*http.Response, error) {
				attempts.Add(1)
				recorder := httptest.NewRecorder()
				tc.handler.ServeHTTP(recorder, r)
				return recorder.Result(), nil
			})
			ingress.http = &peer
			err := mesh.Call(ctx, gateway, ingress.member.Endpoint, mesh.RoutedGuardedVelocityPath,
				ingress.config.Secret, request, nil)
			requireGuardedRelayStatus(t, err, tc.wantHTTP, tc.wantCode)
			if got := attempts.Load(); got != 1 {
				t.Fatalf("relay issued %d peer HTTP requests", got)
			}
		})
	}
}

func guardedVelocityRelayCommand(target foundation.EntityID) mesh.GuardedVelocityRequest {
	return mesh.GuardedVelocityRequest{
		CommandRequest: mesh.CommandRequest{ID: "guarded-relay", Command: entity.Command{
			Target: target, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
		}},
		Condition: entity.PublicUintCondition{Kind: mmo.KindPlayer, Key: mmo.HealthKey, NonZero: true},
	}
}

func requireGuardedRelayStatus(t *testing.T, err error, code int, name string) {
	t.Helper()
	var status *mesh.HTTPError
	if !errors.As(err, &status) || status.Status != code || status.Code != name {
		t.Fatalf("expected HTTP %d %s, got %v", code, name, err)
	}
}
