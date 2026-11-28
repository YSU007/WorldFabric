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
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestConditionedStrikeRoutesAndReplaysAfterPeerReplyLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	game, source, fixture := durableMMOInputFixtureMode(t, ctx, authoritykv.NewMemory(), velocityInputMode{guarded: true, local: true, conditionedStrikes: true})
	ingress, owner := fixture.nodes[0], fixture.nodes[1]
	target, err := game.AddStaticNPC(ctx, "conditioned-peer", foundation.Vec2{X: 1})
	if err != nil {
		t.Fatal(err)
	}
	client := ingress.http
	peer := *client
	var peerCalls atomic.Int32
	peer.Transport = guardedVelocityRelayTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != mesh.RoutedConditionedApplyPath || r.URL.String() != owner.member.Endpoint+mesh.RoutedConditionedApplyPath {
			t.Errorf("unexpected conditioned peer hop %s", r.URL)
			return client.Transport.RoundTrip(r)
		}
		peerCalls.Add(1)
		response, err := client.Transport.RoundTrip(r)
		if err == nil && response.StatusCode == http.StatusOK {
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return response, err
	})
	ingress.http = &peer
	action := profile.StrikeRequest{ID: "peer-reply-loss", Target: target}
	if err := game.Strike(ctx, source, action); !errors.Is(err, profile.ErrUnavailable) {
		t.Fatalf("lost peer acknowledgement = %v", err)
	}
	committed := readTickMover(t, owner, target)
	if string(committed.State.Components[mmo.HealthKey].Data) != "90" {
		t.Fatalf("conditioned peer write missing: %+v", committed)
	}
	sourceBefore := readTickMover(t, ingress, source)
	if _, err := ingress.Command(ctx, mesh.CommandRequest{ID: "move-source-before-retry", Command: entity.Command{
		Target: source, Kind: entity.Move, Vector: foundation.Vec2{X: -1.75}, ExpectedVersion: sourceBefore.State.Version,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := game.Strike(ctx, source, action); err != nil {
		t.Fatal(err)
	}
	replayed := readTickMover(t, owner, target)
	if peerCalls.Load() != 1 || replayed.Revision != committed.Revision {
		t.Fatalf("reply retry repeated the peer effect: calls=%d before=%d after=%d", peerCalls.Load(), committed.Revision, replayed.Revision)
	}
}

func TestConditionedStrikeMixedWorkerNeverFallsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	game, source, fixture := durableMMOInputFixtureMode(t, ctx, authoritykv.NewMemory(), velocityInputMode{guarded: true, local: true, conditionedStrikes: true})
	ingress, owner := fixture.nodes[0], fixture.nodes[1]
	target, err := game.AddStaticNPC(ctx, "older-owner", foundation.Vec2{X: 1})
	if err != nil {
		t.Fatal(err)
	}
	original := ingress.http
	client := *original
	var required atomic.Int32
	var fallback atomic.Int32
	client.Transport = guardedVelocityRelayTransport(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case mesh.RoutedConditionedApplyPath:
			required.Add(1)
			recorder := httptest.NewRecorder()
			http.NotFoundHandler().ServeHTTP(recorder, r)
			return recorder.Result(), nil
		case "/internal/v2/command", "/v2/command":
			fallback.Add(1)
		}
		return original.Transport.RoundTrip(r)
	})
	ingress.http = &client
	action := profile.StrikeRequest{ID: "unsupported-owner", Target: target}
	if err := game.Strike(ctx, source, action); !errors.Is(err, profile.ErrConditionedUnsupported) {
		t.Fatalf("old owner did not fail conditioned Strike closed: %v", err)
	}
	stored := readTickMover(t, owner, target)
	if required.Load() != 1 || fallback.Load() != 0 || string(stored.State.Components[mmo.HealthKey].Data) != "100" {
		t.Fatalf("mixed deployment fell back to an unconditioned write: required=%d fallback=%d target=%+v",
			required.Load(), fallback.Load(), stored)
	}
	var response mesh.ConditionedSource
	err = mesh.Call(ctx, original, ingress.member.Endpoint, mesh.ConditionedSourcePath, ingress.config.ClientToken,
		mesh.EntityRequest{ID: source}, &response)
	requireGuardedRelayStatus(t, err, http.StatusUnauthorized, "unauthorized")

	// Before the owner receives the original request, the now-capable ingress
	// must still reject it if the caller's observation has become stale.
	runtime, err := profilemesh.New(ingress.config, []string{ingress.member.Endpoint}, original)
	if err != nil {
		t.Fatal(err)
	}
	view, anchor, err := runtime.ObserveCommandSource(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ingress.Command(ctx, mesh.CommandRequest{ID: "retreat", Command: entity.Command{
		Target: source, Kind: entity.Move, Vector: foundation.Vec2{X: -1.75}, ExpectedViewVersion: view.Version,
	}}); err != nil {
		t.Fatal(err)
	}
	ingress.http = original
	if err := runtime.ApplyConditioned(ctx, "unsettled", entity.ConditionedCommand{
		Source: anchor, Command: entity.Command{Target: target, Kind: entity.SetComponent, Key: mmo.HealthKey,
			ExpectedViewVersion: stored.State.ViewVersion, Component: entity.Component{Public: true, Data: []byte("0")}},
	}); !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("stale remote source permitted target commit: %v", err)
	}
}

func TestStrikeDefaultsToLegacyCommandAcrossMixedWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	game, source, fixture := durableMMOInputFixtureMode(t, ctx, authoritykv.NewMemory(), velocityInputMode{guarded: true, local: true})
	ingress, owner := fixture.nodes[0], fixture.nodes[1]
	target, err := game.AddStaticNPC(ctx, "legacy-peer", foundation.Vec2{X: 1})
	if err != nil {
		t.Fatal(err)
	}
	original := ingress.http
	client := *original
	var conditioned, legacy atomic.Int32
	client.Transport = guardedVelocityRelayTransport(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case mesh.RoutedConditionedApplyPath:
			conditioned.Add(1)
			recorder := httptest.NewRecorder()
			http.NotFoundHandler().ServeHTTP(recorder, r)
			return recorder.Result(), nil
		case "/internal/v2/command":
			legacy.Add(1)
		}
		return original.Transport.RoundTrip(r)
	})
	ingress.http = &client
	if err := game.Strike(ctx, source, profile.StrikeRequest{ID: "legacy-peer", Target: target}); err != nil {
		t.Fatalf("existing mixed Mesh strike regressed: %v", err)
	}
	stored := readTickMover(t, owner, target)
	if legacy.Load() != 1 || conditioned.Load() != 0 || string(stored.State.Components[mmo.HealthKey].Data) != "90" {
		t.Fatalf("default mixed Mesh selected the wrong write path: legacy=%d conditioned=%d target=%+v",
			legacy.Load(), conditioned.Load(), stored)
	}
}

func TestConditionedStrikeLeavesAttachedMemoryMeshCommandsAvailable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	ingress, owner, config := testMesh(t)
	source, err := ingress.Spawn(ctx, entity.Spec{Kind: mmo.KindPlayer, Position: foundation.Vec2{X: -1}})
	if err != nil {
		t.Fatal(err)
	}
	target, err := owner.Spawn(ctx, entity.Spec{Kind: mmo.KindNPC, Position: foundation.Vec2{X: 1}})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := profilemesh.New(config, []string{ingress.member.Endpoint}, ingress.http)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := runtime.ObserveCommandSource(ctx, source.Entity); !errors.Is(err, profile.ErrConditionedUnsupported) {
		t.Fatalf("directory-backed memory mesh supplied a durable proof: %v", err)
	}
	if err := mesh.Call(ctx, ingress.http, ingress.member.Endpoint, "/v1/apply", config.ClientToken, entity.Command{
		Target: target.Entity, Kind: entity.SetComponent, Key: mmo.HealthKey,
		Component: entity.Component{Public: true, Data: []byte("90")},
	}, nil); err != nil {
		t.Fatalf("existing memory Mesh command path regressed: %v", err)
	}
	if view, found := owner.space.Snapshot(target.Entity); !found || string(view.Components[mmo.HealthKey].Data) != "90" {
		t.Fatalf("existing memory Mesh command failed authoritative mutation: %+v", view)
	}
}
