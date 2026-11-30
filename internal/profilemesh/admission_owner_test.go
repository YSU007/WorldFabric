package profilemesh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestPlayerAdmissionRoutePrefillsFirstGuardedInput(t *testing.T) {
	const ingress, previous, current = "http://ingress", "http://previous", "http://current"
	const id foundation.EntityID = 42
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 10}}
	owner := mesh.Member{Node: "worker", Cell: "cell", Endpoint: previous, Incarnation: "first"}
	spawned := mesh.Authority{Entity: id, Node: owner.Node, Cell: owner.Cell, Epoch: 1, Incarnation: owner.Incarnation, Endpoint: owner.Endpoint}
	for _, test := range []struct {
		name    string
		sticky  bool
		prefill bool
		listed  bool
		status  string
	}{
		{name: "confirmed", sticky: true, prefill: true, listed: true},
		{name: "stale", sticky: true, prefill: true, listed: true, status: mesh.GuardedVelocityNotOwner},
		{name: "unknown", sticky: true, prefill: true, listed: true, status: "unknown"},
		{name: "regular", listed: true},
		{name: "relay", sticky: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var reads, direct, relay, accepted int
			var first mesh.GuardedVelocityRequest
			call := func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				switch req.URL.Path {
				case "/internal/v3/discover":
					return admissionResponse(t, http.StatusOK, "", mesh.Discovery{
						Topology: mesh.Topology{Version: 1, Bounds: bounds, Assignments: []mesh.Assignment{{Cell: owner.Cell, Node: owner.Node, Bounds: bounds}}},
						Members:  []mesh.Member{owner},
					}), nil
				case "/v1/spawn":
					return admissionResponse(t, http.StatusOK, "", spawned), nil
				case mesh.ProfileEntityPath:
					reads++
					endpoint := current
					if !test.listed {
						endpoint = previous
					}
					return admissionResponse(t, http.StatusOK, endpoint, entity.View{ID: id}), nil
				case mesh.GuardedVelocityPath, mesh.RoutedGuardedVelocityPath:
					var input mesh.GuardedVelocityRequest
					if err := json.NewDecoder(req.Body).Decode(&input); err != nil {
						t.Fatal(err)
					}
					if input.Command.Target != id || !input.Condition.NonZero || input.Condition.Kind != mmo.KindPlayer || input.Condition.Key != mmo.HealthKey {
						t.Fatalf("guard changed: %+v", input)
					}
					if req.URL.Host == "previous" {
						direct++
						first = input
						switch test.status {
						case "unknown":
							return nil, io.ErrUnexpectedEOF
						case mesh.GuardedVelocityNotOwner:
							return admissionResponse(t, http.StatusConflict, "", mesh.HTTPError{Code: test.status}), nil
						}
					} else if req.URL.Path == mesh.RoutedGuardedVelocityPath {
						relay++
						if req.URL.Host != "ingress" {
							t.Fatalf("relay used an unconfigured ingress: %v", req.URL)
						}
					} else if test.status == mesh.GuardedVelocityNotOwner && !reflect.DeepEqual(input, first) {
						t.Fatalf("refresh changed the command: before=%+v after=%+v", first, input)
					}
					accepted++
					response := spawned
					response.Endpoint = "http://" + req.URL.Host
					return admissionResponse(t, http.StatusOK, "", response), nil
				}
				return nil, errors.New("unexpected admission request: " + req.URL.Path)
			}
			endpoints := []string{ingress, current}
			if test.listed {
				endpoints = append(endpoints, previous)
			}
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "client", DurableStickyOwnership: test.sticky,
				StickyMotionGuardedRouteHint: test.sticky}, endpoints, &http.Client{Transport: guardedRouteTransport(call)})
			if err != nil {
				t.Fatal(err)
			}
			game, err := mmo.New(runtime, mmo.DefaultConfig())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if _, err := game.AddStaticNPC(ctx, "npc", foundation.Vec2{X: 1}); err != nil || runtime.ownerHints.slot(id).Load() != nil {
				t.Fatalf("NPC creation seeded a route: %v", err)
			}
			if joined, err := game.Join(ctx, profile.JoinRequest{Name: "player", Position: foundation.Vec2{X: 1}}); err != nil || joined != id {
				t.Fatalf("Join returned %d, %v", joined, err)
			}
			if got := runtime.ownerHints.slot(id).Load(); (got != nil && got.admitted) != test.prefill {
				t.Fatalf("unexpected admission route: %+v", got)
			}
			if _, ok := runtime.cachedOwner(id); ok {
				t.Fatal("admission route was exposed to ordinary commands")
			}
			err = game.Input(ctx, id, profile.InputRequest{ID: "first", Velocity: foundation.Vec2{X: 1}})
			wantReads := 0
			if !test.prefill || test.status == mesh.GuardedVelocityNotOwner {
				wantReads = 1
			}
			if reads != wantReads || (direct == 1) != test.prefill || (relay == 1) != !test.listed ||
				(accepted == 1) != (test.status != "unknown") || (err != nil) != (test.status == "unknown") {
				t.Fatalf("first input route: reads=%d direct=%d relay=%d accepted=%d error=%v", reads, direct, relay, accepted, err)
			}
			if test.status == "unknown" {
				err := game.Input(ctx, id, profile.InputRequest{ID: "next", Velocity: foundation.Vec2{X: 1}})
				if err != nil || reads != 1 || accepted != 1 || direct != 1 {
					t.Fatalf("next input after unknown send: reads=%d accepted=%d direct=%d error=%v", reads, accepted, direct, err)
				}
			}
		})
	}
}

func TestPendingJoinSeedsRouteOnlyWithCompleteClaim(t *testing.T) {
	const id foundation.EntityID = 42
	const worker, other = "http://worker", "http://other"
	for _, test := range []struct {
		name      string
		hint      string
		state     mesh.JoinGrantState
		status    int
		wantRoute bool
	}{
		{name: "confirmed", hint: worker, state: mesh.JoinClaimed, status: http.StatusOK, wantRoute: true},
		{name: "legacy_or_replay", state: mesh.JoinClaimed, status: http.StatusOK},
		{name: "unconfigured", hint: other, state: mesh.JoinClaimed, status: http.StatusOK},
		{name: "pending", hint: worker, state: mesh.JoinPending, status: http.StatusOK},
		{name: "claim_conflict", hint: worker, state: mesh.JoinClaimed, status: http.StatusConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			grant := mesh.JoinGrant{Entity: id, State: test.state, Deadline: time.Now()}
			client := &http.Client{Transport: guardedRouteTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				switch req.URL.Path {
				case mesh.PendingJoinLookupPath:
					return admissionResponse(t, http.StatusOK, worker, mesh.PendingJoinLookupResult{Found: true, Grant: grant}), nil
				case mesh.PendingJoinClaimPath:
					return admissionResponse(t, test.status, test.hint, grant), nil
				default:
					return nil, errors.New("unexpected claim request: " + req.URL.Path)
				}
			})}
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "client", DurableStickyOwnership: true,
				StickyMotionGuardedRouteHint: true}, []string{worker}, client)
			if err != nil {
				t.Fatal(err)
			}
			if _, found, err := runtime.LookupPendingJoin(context.Background(), "join"); err != nil || !found || runtime.ownerHints.slot(id).Load() != nil {
				t.Fatalf("lifecycle lookup seeded route: found=%t error=%v", found, err)
			}
			_, err = runtime.ClaimPendingJoin(context.Background(), "join", id, "claimant")
			if (err != nil) != (test.status != http.StatusOK || test.state != mesh.JoinClaimed) ||
				(runtime.cachedGuardedOwner(id) != nil) != test.wantRoute || runtime.cachedGuardedOwner(id) != nil {
				t.Fatalf("unexpected claim admission route or outcome: %v", err)
			}
		})
	}
}

func admissionResponse(t *testing.T, status int, owner string, body any) *http.Response {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	header := make(http.Header)
	if owner != "" {
		header.Set(mesh.OwnerEndpointHintHeader, owner)
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(bytes.NewReader(data))}
}
