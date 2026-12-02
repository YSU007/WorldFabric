package profilemesh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

type guardedRouteTransport func(*http.Request) (*http.Response, error)

func (transport guardedRouteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestStickyGuardedRouteRefreshesAfterUnknownTransportOutcome(t *testing.T) {
	const id = 42
	const oldEndpoint, newEndpoint = "http://previous", "http://current"
	for _, replace := range []bool{false, true} {
		name := "next_request_resolves"
		if replace {
			name = "retains_concurrent_refresh"
		}
		t.Run(name, func(t *testing.T) {
			var runtime *Runtime
			var failed, views, applied int
			client := &http.Client{Transport: guardedRouteTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				header := make(http.Header)
				var body string
				if req.URL.Path == mesh.ProfileEntityPath {
					views++
					header.Set(mesh.OwnerEndpointHintHeader, newEndpoint)
					body = `{"ID":42}`
				} else {
					var input mesh.GuardedVelocityRequest
					if err := json.NewDecoder(req.Body).Decode(&input); err != nil {
						t.Error(err)
						return nil, err
					}
					if req.URL.Host == "previous" {
						failed++
						if input.ID != "before" {
							t.Errorf("old endpoint received %q", input.ID)
						}
						if replace {
							runtime.rememberOwner(id, newEndpoint)
						}
						return nil, io.ErrUnexpectedEOF
					}
					if input.ID != "after" {
						t.Errorf("new endpoint received unknown request %q", input.ID)
					}
					applied++
					body = `{"Entity":42,"Endpoint":"http://current"}`
				}
				return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			var err error
			runtime, err = New(mesh.Config{Secret: "peer", ClientToken: "client", DurableStickyOwnership: true,
				StickyMotionGuardedRouteHint: true}, []string{newEndpoint, oldEndpoint}, client)
			if err != nil {
				t.Fatal(err)
			}
			runtime.rememberOwner(id, oldEndpoint)
			command := entity.Command{Target: id, Kind: entity.SetVelocity}
			condition := entity.PublicUintCondition{Kind: "player", Key: "health"}
			ctx := context.Background()
			if handled, err := runtime.ApplyGuardedVelocity(ctx, "before", command, condition); !handled ||
				err == nil || failed != 1 || views != 0 || applied != 0 {
				t.Fatalf("unknown send retried: handled=%t error=%v failed=%d views=%d applied=%d", handled, err, failed, views, applied)
			}
			if handled, err := runtime.ApplyGuardedVelocity(ctx, "after", command, condition); !handled ||
				err != nil || failed != 1 || (views == 0) != replace || applied != 1 {
				t.Fatalf("new command routing: handled=%t error=%v failed=%d views=%d applied=%d", handled, err, failed, views, applied)
			}
		})
	}
}

func TestStickyGuardedRouteRetainsDenseTenThousandOwners(t *testing.T) {
	const ingress, owner = "http://ingress", "http://owner"
	const movers = 10_000
	condition := entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true}
	for _, test := range []struct {
		name   string
		legacy bool
		reads  int
	}{
		{name: "previous_bound", legacy: true, reads: 3_616},
		{name: "larger_bound"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var reads, writes int
			var expectedID string
			ctx := context.Background()
			client := &http.Client{Transport: guardedRouteTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				switch req.URL.Path {
				case mesh.ProfileEntityPath:
					reads++
					var input mesh.EntityRequest
					if err := json.NewDecoder(req.Body).Decode(&input); err != nil {
						t.Fatal(err)
					}
					return admissionResponse(t, http.StatusOK, owner, entity.View{ID: input.ID}), nil
				case mesh.GuardedVelocityPath:
					writes++
					var input mesh.GuardedVelocityRequest
					if err := json.NewDecoder(req.Body).Decode(&input); err != nil ||
						req.URL.Host != "owner" || input.ID != expectedID || input.Condition != condition {
						t.Fatalf("guarded route changed: endpoint=%s request=%+v err=%v", req.URL.Host, input, err)
					}
					return admissionResponse(t, http.StatusOK, "", mesh.Authority{Entity: input.Command.Target, Endpoint: owner}), nil
				default:
					t.Fatalf("unexpected route: %s", req.URL.Path)
					return nil, nil
				}
			})}
			config := mesh.Config{Secret: "internal", ClientToken: "client", DurableStickyOwnership: true,
				StickyMotionGuardedRouteHint: true}
			runtime, err := New(config, []string{ingress, owner}, client)
			if err != nil {
				t.Fatal(err)
			}
			if test.legacy {
				runtime.ownerHints = make(ownerHintCache, 8192)
			}
			for id := foundation.EntityID(1); id <= movers; id++ {
				runtime.rememberAdmittedOwner(id, owner)
			}
			t.Logf("slots=%d pointer_bytes=%d hint_object_bytes=%d", len(runtime.ownerHints),
				reflect.TypeFor[*ownerHint]().Size(), reflect.TypeFor[ownerHint]().Size())
			for round, operation := range [...]string{"first-input", "next-input"} {
				expectedID = operation
				reads, writes = 0, 0
				for id := foundation.EntityID(1); id <= movers; id++ {
					command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1 + float64(round)}}
					if handled, err := runtime.ApplyGuardedVelocity(ctx, operation, command, condition); !handled || err != nil {
						t.Fatalf("round=%d entity=%d handled=%t err=%v", round, id, handled, err)
					}
				}
				if reads != test.reads || writes != movers {
					t.Fatalf("round=%d route reads=%d expected=%d guarded writes=%d expected=%d", round, reads, test.reads, writes, movers)
				}
				t.Logf("round=%d slots=%d route_reads=%d guarded_writes=%d", round, len(runtime.ownerHints), reads, writes)
			}
		})
	}
}

func TestOwnerHintIgnoresUnconfiguredURLAndPreservesLegacyRead(t *testing.T) {
	var outsideRequests atomic.Int32
	outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		outsideRequests.Add(1)
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
	}))
	defer outside.Close()
	for _, mode := range []string{"legacy", "unconfigured"} {
		t.Run(mode, func(t *testing.T) {
			var primaryCommands, backupCommands atomic.Int32
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case mesh.ProfileEntityPath:
					if mode == "unconfigured" {
						w.Header().Set(mesh.OwnerEndpointHintHeader, outside.URL)
					}
					mesh.WriteJSON(w, http.StatusOK, entity.View{ID: 1, Kind: "player", Version: 1})
				case "/v2/command":
					primaryCommands.Add(1)
					mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
				default:
					http.NotFound(w, r)
				}
			}))
			defer primary.Close()
			backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				backupCommands.Add(1)
				mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
			}))
			defer backup.Close()
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{primary.URL, backup.URL}, primary.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if view, err := runtime.View(ctx, 1); err != nil || view.ID != 1 {
				t.Fatalf("v3 entity view = %+v, %v", view, err)
			}
			if err := runtime.Apply(ctx, "stable-input", entity.Command{Target: 1, Kind: entity.SetVelocity}); err != nil {
				t.Fatal(err)
			}
			if primaryCommands.Load() != 1 || backupCommands.Load() != 0 || outsideRequests.Load() != 0 {
				t.Fatalf("requests primary=%d, backup=%d, outside=%d", primaryCommands.Load(), backupCommands.Load(), outsideRequests.Load())
			}
		})
	}
}

func TestOwnerHintPreservesCommandIDDuringEndpointFallback(t *testing.T) {
	const commandID = "current-operation"
	readCommand := func(w http.ResponseWriter, r *http.Request) {
		t.Helper()
		var request mesh.CommandRequest
		if err := mesh.Decode(w, r, &request); err != nil || request.ID != commandID || request.Command.Target != 1 {
			t.Errorf("bad retried command %+v, %v", request, err)
		}
	}
	var preferredCalls, primaryCalls atomic.Int32
	preferred := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		preferredCalls.Add(1)
		readCommand(w, r)
		mesh.WriteError(w, http.StatusConflict, "stale_authority", "test route changed")
	}))
	defer preferred.Close()
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == mesh.ProfileEntityPath {
			w.Header().Set(mesh.OwnerEndpointHintHeader, preferred.URL)
			mesh.WriteJSON(w, http.StatusOK, entity.View{ID: 1, Kind: "player", Version: 1})
			return
		}
		primaryCalls.Add(1)
		readCommand(w, r)
		if preferredCalls.Load() != 1 {
			t.Error("primary was called before the hinted endpoint")
		}
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
	}))
	defer primary.Close()
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{primary.URL, preferred.URL}, primary.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := runtime.View(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Apply(ctx, commandID, entity.Command{Target: 1, Kind: entity.SetVelocity}); err != nil {
		t.Fatal(err)
	}
	if preferredCalls.Load() != 1 || primaryCalls.Load() != 1 {
		t.Fatalf("fallback used %d preferred and %d primary calls", preferredCalls.Load(), primaryCalls.Load())
	}
}

func TestOwnerHintExpiresAndBoundsCollisionStorage(t *testing.T) {
	const entityID = foundation.EntityID(7)
	runtime := &Runtime{endpoints: []string{"http://first", "http://preferred"}, ownerHints: make(ownerHintCache, ownerHintSlots)}
	runtime.guardedEndpoints = runtime.endpoints
	runtime.rememberOwner(entityID, "http://preferred")
	if runtime.preferredOwner(entityID) != 1 {
		t.Fatal("fresh hint was ignored")
	}
	slot := runtime.ownerHints.slot(entityID)
	slot.Store(&ownerHint{entity: entityID, endpoint: 1, readAt: time.Now().Add(-2 * ownerHintAge)})
	if runtime.preferredOwner(entityID) != 0 {
		t.Fatal("expired hint was retained")
	}
	collision := entityID + ownerHintSlots
	runtime.rememberOwner(collision, "http://preferred")
	if runtime.preferredOwner(entityID) != 0 || runtime.preferredOwner(collision) != 1 {
		t.Fatal("slot collision reused another entity's hint")
	}
	runtime.rememberOwner(collision, "")
	if runtime.preferredOwner(collision) != 0 {
		t.Fatal("latest legacy response did not clear its prior hint")
	}
}

func TestGuardedVelocitySuppressesOldPeerProbeAndRequiresTrustedEndpoint(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case mesh.GuardedVelocityPath:
			attempts.Add(1)
			if !mesh.Authorized(r, "peer") {
				t.Error("guarded command did not use the internal token")
			}
			http.NotFound(w, r)
		case mesh.ProfileEntityPath:
			w.Header().Set(mesh.OwnerEndpointHintHeader, "http://"+r.Host)
			mesh.WriteJSON(w, http.StatusOK, entity.View{ID: 42})
		}
	}))
	defer server.Close()
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	command := entity.Command{Target: 42, Kind: entity.SetVelocity}
	condition := entity.PublicUintCondition{Kind: "fixture", Key: "number"}
	for range 2 {
		if _, err := runtime.View(ctx, command.Target); err != nil {
			t.Fatal(err)
		}
		if handled, err := runtime.ApplyGuardedVelocity(ctx, "fixture", command, condition); handled || err != nil {
			t.Fatalf("expected explicit fallback on old Worker, got %v, %v", handled, err)
		}
	}
	if attempts.Load() != 1 {
		t.Fatalf("old Worker received %d guarded requests", attempts.Load())
	}
	runtime.rememberOwner(command.Target, "http://not-configured.invalid")
	if _, ok := runtime.cachedOwner(command.Target); ok {
		t.Fatal("unconfigured endpoint was recorded")
	}
}

func TestGuardedVelocityBoundsKnownStaleRefresh(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   string
		calls  int32
		views  int32
		want   error
		delays int32
		legacy bool
		freeze bool
	}{
		{name: "known stale retry is bounded", status: http.StatusConflict, code: "stale_authority", calls: 5, views: 4, want: ErrUnavailable},
		{name: "frozen owner can resume after the delay", status: http.StatusConflict, code: "authority_migrating", calls: 3, views: 2, delays: 2},
		{name: "legacy after confirmed route loss is unavailable", status: http.StatusConflict, code: mesh.GuardedVelocityNotOwner, calls: 1, views: 1, want: ErrUnavailable, legacy: true},
		{name: "different operation with the same ID is terminal", status: http.StatusConflict, code: "operation_conflict", calls: 1, want: profile.ErrConflict},
		{name: "uncertain write is terminal", status: http.StatusServiceUnavailable, code: mesh.GuardedVelocityNotOwner, calls: 1, want: ErrUnavailable},
		{name: "uncertain write after a safe retry is terminal", status: http.StatusServiceUnavailable, code: "stale_authority", calls: 2, views: 1, want: ErrUnavailable, freeze: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const id = 42
			var guards, views atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case mesh.GuardedVelocityPath:
					guards.Add(1)
					var request mesh.GuardedVelocityRequest
					if err := mesh.Decode(w, r, &request); err != nil || request.ID != "same-input" ||
						request.Command.Target != id || request.Condition.Key != "number" {
						t.Errorf("guard request changed on refresh: %+v, %v", request, err)
					}
					if tc.freeze && guards.Load() == 1 {
						mesh.WriteError(w, http.StatusConflict, "authority_migrating", "frozen before the guarded write")
						return
					}
					if tc.delays > 0 && guards.Load() > tc.delays {
						mesh.WriteJSON(w, http.StatusOK, mesh.Authority{Entity: id, Endpoint: "http://" + r.Host})
						return
					}
					mesh.WriteError(w, tc.status, tc.code, "test")
				case mesh.ProfileEntityPath:
					views.Add(1)
					if !tc.legacy {
						w.Header().Set(mesh.OwnerEndpointHintHeader, "http://"+r.Host)
					}
					mesh.WriteJSON(w, http.StatusOK, entity.View{ID: id})
				default:
					t.Errorf("unexpected request path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{server.URL}, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			runtime.rememberOwner(id, server.URL)
			handled, err := runtime.ApplyGuardedVelocity(context.Background(), "same-input",
				entity.Command{Target: id, Kind: entity.SetVelocity}, entity.PublicUintCondition{Kind: "fixture", Key: "number"})
			if !handled || !errors.Is(err, tc.want) || guards.Load() != tc.calls || views.Load() != tc.views {
				t.Fatalf("guard result=%t error=%v guards=%d views=%d", handled, err, guards.Load(), views.Load())
			}
		})
	}
}

func TestGuardedVelocityRefreshValidatesHintsAndDoesNotRedirect(t *testing.T) {
	var outsideCalls atomic.Int32
	outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outsideCalls.Add(1)
		http.NotFound(w, r)
	}))
	defer outside.Close()
	for _, tc := range []struct {
		name     string
		hint     string
		entity   foundation.EntityID
		redirect bool
		wantErr  bool
	}{
		{name: "absent legacy hint", entity: 42},
		{name: "malformed hint", entity: 42, hint: outside.URL + "/not-an-ingress", wantErr: true},
		{name: "different entity", entity: 43, hint: outside.URL, wantErr: true},
		{name: "redirect", redirect: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			ingress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != mesh.ProfileEntityPath || !mesh.Authorized(r, "peer") {
					t.Errorf("unexpected configured request %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if tc.redirect {
					http.Redirect(w, r, outside.URL+mesh.ProfileEntityPath, http.StatusTemporaryRedirect)
					return
				}
				w.Header().Set(mesh.OwnerEndpointHintHeader, tc.hint)
				mesh.WriteJSON(w, http.StatusOK, entity.View{ID: tc.entity})
			}))
			defer ingress.Close()
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{ingress.URL}, ingress.Client())
			if err != nil {
				t.Fatal(err)
			}
			handled, err := runtime.ApplyGuardedVelocity(context.Background(), "fixture",
				entity.Command{Target: 42, Kind: entity.SetVelocity}, entity.PublicUintCondition{Kind: "fixture", Key: "number"})
			if handled != tc.wantErr || (err != nil) != tc.wantErr || calls.Load() != 1 || outsideCalls.Load() != 0 {
				t.Fatalf("guard result=%t error=%v configured=%d outside=%d", handled, err, calls.Load(), outsideCalls.Load())
			}
		})
	}
}

func TestStickyGuardedRouteRetainsOnlyTheFencedWriteHint(t *testing.T) {
	const id foundation.EntityID = 42
	for _, tc := range []struct {
		name        string
		status      int
		wantRefresh int32
		wantError   bool
	}{
		{"current", http.StatusOK, 0, false},
		{"known owner change", http.StatusConflict, 1, false},
		{"unknown write", http.StatusServiceUnavailable, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var oldCalls, newCalls, reads atomic.Int32
			accept := func(w http.ResponseWriter, r *http.Request) {
				var req mesh.GuardedVelocityRequest
				if !mesh.Authorized(r, "peer") || r.URL.Path != mesh.GuardedVelocityPath ||
					mesh.Decode(w, r, &req) != nil || req.ID != "original-id" || req.Command.Target != id {
					t.Error("guarded input changed identity on the selected route")
				}
				mesh.WriteJSON(w, http.StatusOK, mesh.Authority{Entity: id, Endpoint: "http://" + r.Host})
			}
			current := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == mesh.ProfileEntityPath {
					reads.Add(1)
					w.Header().Set(mesh.OwnerEndpointHintHeader, "http://"+r.Host)
					mesh.WriteJSON(w, http.StatusOK, entity.View{ID: id})
					return
				}
				newCalls.Add(1)
				accept(w, r)
			}))
			defer current.Close()
			previous := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				oldCalls.Add(1)
				if tc.status == http.StatusOK {
					accept(w, r)
					return
				}
				mesh.WriteError(w, tc.status, mesh.GuardedVelocityNotOwner, "test response")
			}))
			defer previous.Close()
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "client", DurableStickyOwnership: true,
				StickyMotionGuardedRouteHint: true}, []string{current.URL, previous.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			runtime.ownerHints.slot(id).Store(&ownerHint{entity: id, endpoint: 1, readAt: time.Now().Add(-5 * time.Second)})
			if _, ok := runtime.cachedOwner(id); ok {
				t.Fatal("extended hint changed the ordinary view and command boundary")
			}
			handled, err := runtime.ApplyGuardedVelocity(context.Background(), "original-id",
				entity.Command{Target: id, Kind: entity.SetVelocity}, entity.PublicUintCondition{Kind: "player", Key: "health"})
			if !handled || (err != nil) != tc.wantError || oldCalls.Load() != 1 || reads.Load() != tc.wantRefresh ||
				newCalls.Load() != tc.wantRefresh {
				t.Fatalf("unexpected guarded routing: handled=%t err=%v old=%d new=%d reads=%d",
					handled, err, oldCalls.Load(), newCalls.Load(), reads.Load())
			}
		})
	}
}

func TestStickyGuardedHintsRetainLargeActiveRoster(t *testing.T) {
	const endpoint = "http://worker"
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "world",
		DurableStickyOwnership: true, StickyMotionGuardedRouteHint: true}, []string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for id := foundation.EntityID(1); id <= 5000; id++ {
		runtime.rememberOwner(id, endpoint)
	}
	for id := foundation.EntityID(1); id <= 5000; id++ {
		if hint := runtime.cachedGuardedOwner(id); hint == nil || hint.endpoint != 0 {
			t.Fatalf("lost guarded routing hint for entity %d", id)
		}
	}
}

func TestGuardedBackupEndpointIsOnlyUsedForExplicitlyAllowedFencedWrites(t *testing.T) {
	const ingress, backup, elsewhere = "http://ingress", "http://backup", "http://elsewhere"
	const id foundation.EntityID = 42
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	condition := entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true}
	for _, tc := range []struct {
		name       string
		owner      string
		guardHost  string
		guardPath  string
		status     int
		wantAcks   uint64
		unknown    bool
		missing    bool
		suppressed bool
		ackURL     string
		omitEpoch  bool
	}{
		{name: "direct configured backup", owner: backup, guardHost: "backup", guardPath: mesh.GuardedVelocityPath,
			status: http.StatusOK, wantAcks: 1},
		{name: "different authority address does not count as backup acknowledgement", owner: backup, guardHost: "backup",
			guardPath: mesh.GuardedVelocityPath, status: http.StatusOK, ackURL: elsewhere},
		{name: "incomplete authority does not count as backup acknowledgement", owner: backup, guardHost: "backup",
			guardPath: mesh.GuardedVelocityPath, status: http.StatusOK, omitEpoch: true},
		{name: "unlisted owner stays on ingress relay", owner: elsewhere, guardHost: "ingress", guardPath: mesh.RoutedGuardedVelocityPath,
			status: http.StatusOK},
		{name: "direct write never follows redirect", owner: backup, guardHost: "backup", guardPath: mesh.GuardedVelocityPath,
			status: http.StatusTemporaryRedirect},
		{name: "unknown direct write is not retried", owner: backup, guardHost: "backup", guardPath: mesh.GuardedVelocityPath, unknown: true},
		{name: "missing backup route keeps guarded ingress fallback", owner: backup, guardHost: "ingress",
			guardPath: mesh.RoutedGuardedVelocityPath, status: http.StatusOK, missing: true},
		{name: "missing direct route and unsupported relay permit legacy input", owner: backup, guardHost: "ingress",
			guardPath: mesh.RoutedGuardedVelocityPath, status: http.StatusNotImplemented, missing: true},
		{name: "suppressed backup and unsupported relay permit legacy input", owner: backup, guardHost: "ingress",
			guardPath: mesh.RoutedGuardedVelocityPath, status: http.StatusNotImplemented, suppressed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var guardCalls, views, ordinary int
			client := &http.Client{Transport: guardedRouteTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				switch req.URL.Path {
				case mesh.ProfileEntityPath:
					views++
					if req.URL.Host != "ingress" || !mesh.Authorized(req, "peer") {
						t.Fatalf("View escaped authenticated ingress: %s", req.URL)
					}
					return admissionResponse(t, http.StatusOK, tc.owner, entity.View{ID: id}), nil
				case mesh.GuardedVelocityPath, mesh.RoutedGuardedVelocityPath:
					guardCalls++
					var input mesh.GuardedVelocityRequest
					if err := json.NewDecoder(req.Body).Decode(&input); err != nil ||
						input.ID != "stable" || !reflect.DeepEqual(input.Command, command) || input.Condition != condition ||
						!mesh.Authorized(req, "peer") {
						t.Fatalf("guarded write escaped its contract: %s %+v %v", req.URL, input, err)
					}
					if tc.missing && guardCalls == 1 {
						if req.URL.Host != "backup" || req.URL.Path != mesh.GuardedVelocityPath {
							t.Fatalf("first write must use backup: %s", req.URL)
						}
						return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": {"text/plain; charset=utf-8"}},
							Body: io.NopCloser(strings.NewReader("404 page not found\n"))}, nil
					}
					if req.URL.Host != tc.guardHost || req.URL.Path != tc.guardPath {
						t.Fatalf("guarded write sent to unexpected address: %s", req.URL)
					}
					if tc.unknown {
						return nil, io.ErrUnexpectedEOF
					}
					if tc.status == http.StatusNotImplemented {
						return admissionResponse(t, tc.status, "", mesh.HTTPError{Code: mesh.GuardedVelocityUnsupported,
							Message: "owner has no guarded route"}), nil
					}
					ack := mesh.Authority{Entity: id, Endpoint: tc.owner, Epoch: 2, Node: "spare", Incarnation: "spare-epoch"}
					if tc.ackURL != "" {
						ack.Endpoint = tc.ackURL
					}
					if tc.omitEpoch {
						ack.Epoch = 0
					}
					resp := admissionResponse(t, tc.status, "", ack)
					if tc.status == http.StatusTemporaryRedirect {
						resp.Header.Set("Location", elsewhere+mesh.GuardedVelocityPath)
					}
					return resp, nil
				case "/v2/command":
					ordinary++
					if req.URL.Host != "ingress" || !mesh.Authorized(req, "client") {
						t.Fatalf("ordinary command escaped ingress: %s", req.URL)
					}
					return admissionResponse(t, http.StatusOK, "", mesh.Empty{}), nil
				default:
					t.Fatalf("unexpected request: %s", req.URL)
					return nil, nil
				}
			})}
			config := mesh.Config{Secret: "peer", ClientToken: "client", StickyMotionGuardedRouteHint: true,
				DurableStickyOwnership: true, Standby: []mesh.Standby{{Node: "spare", Cell: "west"}},
				GuardedInputEndpoints: []string{backup}}
			runtime, err := New(config, []string{ingress}, client)
			if err != nil {
				t.Fatal(err)
			}
			// The trusted list is copied once. A caller cannot modify it
			// after creating the runtime.
			config.GuardedInputEndpoints[0] = elsewhere
			if tc.suppressed {
				runtime.rememberOwner(id, backup)
				runtime.guardRetry[len(runtime.endpoints)].Store(time.Now().Add(time.Minute).UnixNano())
			}
			ctx := context.Background()
			handled, err := runtime.ApplyGuardedVelocity(ctx, "stable", command, condition)
			wantCalls := 1
			if tc.missing {
				wantCalls++
			}
			legacy := tc.status == http.StatusNotImplemented
			if handled == legacy || (err == nil) != (tc.status == http.StatusOK || legacy) ||
				guardCalls != wantCalls || views != wantCalls {
				t.Fatalf("guarded input result: handled=%t calls=%d views=%d err=%v", handled, guardCalls, views, err)
			}
			if acks := runtime.GuardedBackupAcknowledgements(); acks != tc.wantAcks {
				t.Fatalf("backup ack counter %d, want %d", acks, tc.wantAcks)
			}
			// Refresh an ordinary View too. Its owner hint must still
			// remain ineligible for ordinary owner-cache routing.
			if _, err := runtime.View(ctx, id); err != nil {
				t.Fatal(err)
			}
			if _, cached := runtime.cachedOwner(id); cached {
				t.Fatal("guard-only endpoint entered the ordinary owner cache path")
			}
			if err := runtime.Apply(ctx, "ordinary", command); err != nil || ordinary != 1 {
				t.Fatalf("ordinary command: calls=%d error=%v", ordinary, err)
			}
		})
	}
}

func TestGuardedBackupHintDoesNotEvictCollidingOrdinaryOwner(t *testing.T) {
	const ingress, owner, backup = "http://ingress", "http://owner", "http://backup"
	config := mesh.Config{Secret: "peer", ClientToken: "client", StickyMotionGuardedRouteHint: true,
		DurableStickyOwnership: true, Standby: []mesh.Standby{{Node: "spare", Cell: "west"}},
		GuardedInputEndpoints: []string{backup}}
	runtime, err := New(config, []string{ingress, owner}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const id foundation.EntityID = 42
	collision := id + foundation.EntityID(len(runtime.ownerHints))
	runtime.rememberOwner(id, owner)
	runtime.rememberAdmittedOwner(collision, backup)
	hint := runtime.rememberOwner(collision, backup)
	if hint == nil || hint.endpoint != 2 {
		t.Fatal("current guarded resolution lost its trusted endpoint")
	}
	if ordinary, ok := runtime.cachedOwner(id); !ok || ordinary != 1 {
		t.Fatal("guard-only cache writes evicted another entity's ingress hint")
	}
}
