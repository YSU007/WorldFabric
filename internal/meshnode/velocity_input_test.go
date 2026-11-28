package meshnode

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestDurableVelocityCommandObservesMotionBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &tickKV{Store: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	start := tickMover(t, node)
	if err := node.install(start); err != nil {
		t.Fatal(err)
	}

	motionStarted, releaseMotion := make(chan struct{}), make(chan struct{})
	defer closeUnlessClosed(releaseMotion)
	kv.hook = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
		close(motionStarted)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-releaseMotion:
			return kv.Store.Transact(ctx, checks, writes)
		}
	}
	tick := make(chan error, 1)
	go func() { tick <- node.tick(ctx) }()
	select {
	case <-motionStarted:
	case <-ctx.Done():
		t.Fatal("motion did not reach the durable compare-and-write")
	}

	command := mesh.CommandRequest{ID: "velocity-after-motion", Command: entity.Command{
		Target: start.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
		ExpectedViewVersion: start.State.ViewVersion,
	}}
	applied := make(chan error, 1)
	go func() {
		_, err := node.Command(ctx, command)
		applied <- err
	}()
	select {
	case err := <-applied:
		t.Fatalf("velocity command skipped the motion barrier: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseMotion)
	if err := <-tick; err != nil {
		t.Fatal(err)
	}
	if err := <-applied; !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("command did not check post-motion view version: %v", err)
	}
	got := readTickMover(t, node, start.Authority.Entity)
	if got.State.Position.X != .001 || got.State.Velocity != start.State.Velocity || got.State.Version != start.State.Version+1 {
		t.Fatalf("stale velocity changed canonical motion: %+v", got)
	}
}

func TestDurableMMOVelocityInputAcrossOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	game, player, fixture := durableMMOInputFixture(t, ctx, authoritykv.NewMemory(), false)
	request := profile.InputRequest{ID: "move-east", Velocity: foundation.Vec2{X: 2}}
	if err := game.Input(ctx, player, request); err != nil {
		t.Fatal(err)
	}
	if err := game.Input(ctx, player, request); err != nil {
		t.Fatalf("duplicate input: %v", err)
	}
	request.Velocity.X++
	if err := game.Input(ctx, player, request); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("operation ID collision: %v", err)
	}
	got := readTickMover(t, fixture.nodes[1], player)
	if !fixture.nodes[1].owns(got) || got.State.Version != 2 || got.State.ViewVersion != 1 || got.State.Velocity.X != 2 {
		t.Fatalf("routed velocity = %+v", got)
	}
}

func TestDurableMMOVelocityInputUsesConfiguredAuthorityIngress(t *testing.T) {
	for _, tc := range []struct {
		name   string
		hint   bool
		worker uint64
		routed uint64
		routes int32
	}{
		{name: "legacy", worker: 3, routed: 1, routes: 1},
		{name: "hint", hint: true, worker: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
			game, player, fixture := durableMMOInputFixtureMode(t, ctx, kv,
				velocityInputMode{dualIngress: true, ownerHint: tc.hint})
			workerBefore, routedBefore := fixture.peerRequests.Load(), fixture.routedCommands.Load()
			request := profile.InputRequest{ID: "drive", Velocity: foundation.Vec2{X: 2}}
			if err := game.Input(ctx, player, request); err != nil {
				t.Fatal(err)
			}
			worker, routed := fixture.peerRequests.Load()-workerBefore, fixture.routedCommands.Load()-routedBefore
			if worker != tc.worker || routed != tc.routed {
				t.Fatalf("input used %d Worker and %d routed requests, wanted %d and %d", worker, routed, tc.worker, tc.routed)
			}
			kv.assertCalls(t, tc.routes, 1, 1)
			current := readTickMover(t, fixture.nodes[1], player)
			if !fixture.nodes[1].owns(current) || current.State.Version != 2 || current.State.Velocity != request.Velocity {
				t.Fatalf("unexpected canonical input: %+v", current)
			}
		})
	}
}

func TestDurableMMOVelocityInputFollowsAuthorityAfterHintBecomesStale(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, player, fixture := durableMMOInputFixture(t, ctx, authoritykv.NewMemory(), false)
	newOwner, oldOwner := fixture.nodes[0], fixture.nodes[1]
	runtime, err := profilemesh.New(newOwner.config, []string{newOwner.member.Endpoint, oldOwner.member.Endpoint}, newOwner.http)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.View(ctx, player); err != nil {
		t.Fatal(err)
	}
	before := readTickMover(t, oldOwner, player)
	if _, err := oldOwner.Command(ctx, mesh.CommandRequest{ID: "migrate-before-input", Command: entity.Command{
		Target: player, Kind: entity.Move, Vector: foundation.Vec2{X: -1},
	}}); err != nil {
		t.Fatal(err)
	}
	moved := readTickMover(t, newOwner, player)
	if !newOwner.owns(moved) || moved.Authority.Epoch != before.Authority.Epoch+1 {
		t.Fatalf("fixture did not transfer ownership: %+v", moved)
	}
	workerBefore, routedBefore := fixture.peerRequests.Load(), fixture.routedCommands.Load()
	command := entity.Command{
		Target: player, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}, ExpectedVersion: moved.State.Version,
	}
	if err := runtime.Apply(ctx, "stable-stale-hint", command); err != nil {
		t.Fatal(err)
	}
	if worker, routed := fixture.peerRequests.Load()-workerBefore, fixture.routedCommands.Load()-routedBefore; worker != 2 || routed != 1 {
		t.Fatalf("stale hint used %d Worker and %d routed requests", worker, routed)
	}
	if err := runtime.Apply(ctx, "stable-stale-hint", command); err != nil {
		t.Fatalf("receipt failed through the stale hint: %v", err)
	}
	final := readTickMover(t, newOwner, player)
	if final.Authority != moved.Authority || final.Fencing != moved.Fencing ||
		final.State.Version != moved.State.Version+1 || final.State.Velocity != command.Vector {
		t.Fatalf("stale hint did not preserve exactly one canonical update: %+v", final)
	}
}

func TestGuardedMMOVelocityUsesOneWorkerCallAndDoesNotReplayUnknown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	game, player, fixture := durableMMOInputFixtureMode(t, ctx, kv,
		velocityInputMode{dualIngress: true, ownerHint: true, guarded: true})
	node := fixture.nodes[1]
	forged := mesh.GuardedVelocityRequest{
		CommandRequest: mesh.CommandRequest{ID: "untrusted-guard", Command: entity.Command{
			Target: player, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
		}},
		Condition: entity.PublicUintCondition{Kind: mmo.KindPlayer, Key: mmo.HealthKey},
	}
	var status *mesh.HTTPError
	if err := mesh.Call(ctx, node.http, node.member.Endpoint, mesh.GuardedVelocityPath, node.config.ClientToken, forged, nil); !errors.As(err, &status) || status.Status != http.StatusUnauthorized {
		t.Fatalf("client transport token could use the guarded profile endpoint: %v", err)
	}
	kv.assertCalls(t, 0, 0, 0)
	before := fixture.peerRequests.Load()
	input := profile.InputRequest{ID: "guarded-input", Velocity: foundation.Vec2{X: 2}}
	kv.loseAck.Store(true)
	if err := game.Input(ctx, player, input); !errors.Is(err, profilemesh.ErrUnavailable) {
		t.Fatalf("lost CAS acknowledgement returned %v", err)
	}
	kv.assertCalls(t, 0, 1, 1)
	if calls := fixture.peerRequests.Load() - before; calls != 1 {
		t.Fatalf("unknown result triggered %d Worker calls", calls)
	}
	if err := game.Input(ctx, player, input); err != nil {
		t.Fatal(err)
	}
	kv.assertCalls(t, 0, 1, 0)
	record := readTickMover(t, node, player)
	if record.State.Version != 2 || record.State.ViewVersion != 1 || record.State.Velocity != input.Velocity {
		t.Fatalf("guarded receipt applied movement twice or changed public state: %+v", record)
	}

	// A freshly defeated actor must fail the business guard even when the
	// command receipt still exists. A stop from the same actor is permitted.
	defeatVelocityPlayer(t, ctx, node, record)
	if err := game.Input(ctx, player, input); !errors.Is(err, mmo.ErrDefeated) {
		t.Fatalf("expected defeated prior to receipt replay, got %v", err)
	}
	kv.assertCalls(t, 0, 1, 0)
	if err := game.Input(ctx, player, profile.InputRequest{ID: "guarded-stop"}); err != nil {
		t.Fatal(err)
	}
	kv.assertCalls(t, 0, 1, 1)
}

func TestGuardedMMOVelocityRefreshesAfterAuthorityMoves(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var paths []string
	game, player, fixture := durableMMOInputFixtureMode(t, ctx, authoritykv.NewMemory(),
		velocityInputMode{dualIngress: true, ownerHint: true, guarded: true,
			observeResponse: func(req *http.Request, _ *http.Response) { paths = append(paths, req.URL.Path) }})
	target, source := fixture.nodes[0], fixture.nodes[1]
	if _, err := source.Command(ctx, mesh.CommandRequest{ID: "reassign-guarded-input", Command: entity.Command{
		Kind: entity.Move, Target: player, Vector: foundation.Vec2{X: -1},
	}}); err != nil {
		t.Fatal(err)
	}
	before := readTickMover(t, target, player)
	calls := fixture.peerRequests.Load()
	paths = nil
	input := profile.InputRequest{ID: "guarded-after-move", Velocity: foundation.Vec2{X: 2}}
	if err := game.Input(ctx, player, input); err != nil {
		t.Fatal(err)
	}
	if got := fixture.peerRequests.Load() - calls; got != 3 ||
		!slices.Equal(paths, []string{mesh.GuardedVelocityPath, mesh.ProfileEntityPath, mesh.GuardedVelocityPath}) {
		t.Fatalf("expected stale guard then View+guarded retry, got %d Worker calls: %v", got, paths)
	}
	calls = fixture.peerRequests.Load()
	if err := game.Input(ctx, player, input); err != nil {
		t.Fatal(err)
	}
	if got := fixture.peerRequests.Load() - calls; got != 1 {
		t.Fatalf("refreshed owner used %d Worker calls", got)
	}
	final := readTickMover(t, target, player)
	if !target.owns(final) || final.Authority != before.Authority ||
		final.State.Version != before.State.Version+1 || final.State.Velocity != input.Velocity {
		t.Fatalf("unexpected duplicate or stale update after handoff: %+v", final)
	}
}

func TestGuardedMMOVelocityRejectsDefeatAfterOwnerRefresh(t *testing.T) {
	for _, stale := range []bool{false, true} {
		name := "cold"
		if stale {
			name = "stale"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var player foundation.EntityID
			var owner *Node
			var defeated authority.Record
			var paths []string
			mode := velocityInputMode{
				dualIngress: true, ownerHint: true, guarded: true, coldGuardHint: !stale,
				observeResponse: func(req *http.Request, response *http.Response) {
					if owner == nil {
						return
					}
					paths = append(paths, req.URL.Path)
					if req.URL.Path == mesh.ProfileEntityPath && response.StatusCode == http.StatusOK && defeated.Revision == 0 {
						if hint := response.Header.Get(mesh.OwnerEndpointHintHeader); hint != owner.member.Endpoint {
							t.Fatalf("view did not describe owner %s: %q", owner.member.Endpoint, hint)
						}
						defeated = defeatVelocityPlayer(t, ctx, owner, readTickMover(t, owner, player))
					}
				},
			}
			game, player, fixture := durableMMOInputFixtureMode(t, ctx, authoritykv.NewMemory(), mode)
			owner = fixture.nodes[1]
			if stale {
				if _, err := owner.Command(ctx, mesh.CommandRequest{ID: "handoff-before-defeat", Command: entity.Command{
					Target: player, Kind: entity.Move, Vector: foundation.Vec2{X: -1},
				}}); err != nil {
					t.Fatal(err)
				}
				owner = fixture.nodes[0]
			}
			before := readTickMover(t, owner, player)
			input := profile.InputRequest{ID: "drive-after-defeat", Velocity: foundation.Vec2{X: 2}}
			if err := game.Input(ctx, player, input); !errors.Is(err, mmo.ErrDefeated) {
				t.Fatalf("movement after defeat returned %v", err)
			}
			want := []string{mesh.ProfileEntityPath, mesh.GuardedVelocityPath}
			if stale {
				want = append([]string{mesh.GuardedVelocityPath}, want...)
			}
			if !slices.Equal(paths, want) {
				t.Fatalf("unexpected paths after defeat: %v", paths)
			}
			final := readTickMover(t, owner, player)
			if defeated.Revision <= before.Revision || final.Revision != defeated.Revision ||
				final.Authority != before.Authority || final.Fencing != before.Fencing || final.State.Velocity != before.State.Velocity {
				t.Fatalf("rejected input changed the defeated actor: %+v", final)
			}
		})
	}
}

func defeatVelocityPlayer(t *testing.T, ctx context.Context, node *Node, record authority.Record) authority.Record {
	t.Helper()
	state, err := entity.Restore(record.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: record.Authority.Entity, Kind: entity.SetComponent, Key: mmo.HealthKey,
		Component: entity.Component{Public: true, Data: []byte("0")}}); err != nil {
		t.Fatal(err)
	}
	defeated, err := node.store.Commit(ctx, node.identity(), record, authority.Update{State: state.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	return defeated
}

func BenchmarkDurableMMOVelocityInput(b *testing.B) {
	for _, mode := range []velocityInputMode{
		{name: "local", local: true},
		{name: "remote"},
		{name: "remote-two-ingress-control", dualIngress: true},
		{name: "remote-two-ingress-hint", dualIngress: true, ownerHint: true},
		{name: "local-guarded", local: true, guarded: true},
		{name: "remote-two-ingress-guarded", dualIngress: true, ownerHint: true, guarded: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			b.StopTimer()
			kv, kvRequests := controlledHandoffBackend(b)
			game, player, fixture := durableMMOInputFixtureMode(b, ctx, kv, mode)
			var measuredKV, measuredWorker, measuredRouted uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				request := profile.InputRequest{
					ID: strconv.Itoa(i), Velocity: foundation.Vec2{X: 1 - float64(2*(i%2))},
				}
				kvBefore, workerBefore := kvRequests.Load(), fixture.peerRequests.Load()
				routedBefore := fixture.routedCommands.Load()
				b.StartTimer()
				err := game.Input(ctx, player, request)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				measuredKV += kvRequests.Load() - kvBefore
				measuredWorker += fixture.peerRequests.Load() - workerBefore
				measuredRouted += fixture.routedCommands.Load() - routedBefore
				// Each distinct input has a receipt. Retain only the fixed
				// cohort and prune this fixture's receipt outside the timer.
				fixture.prune(b, ctx, fixture.prefix+"receipts/", 1)
			}
			final, err := fixture.nodes[0].store.Get(ctx, player)
			if err != nil || final.State.Version != foundation.Version(b.N)+1 || final.State.ViewVersion != 1 {
				b.Fatalf("canonical velocity = %+v err=%v", final, err)
			}
			b.ReportMetric(float64(measuredWorker)/float64(b.N), "worker_http/op")
			b.ReportMetric(float64(measuredRouted)/float64(b.N), "routed_worker_http/op")
			if _, native := kv.(*authoritykv.Etcd); native {
				b.ReportMetric(float64(measuredKV)/float64(b.N), "kv_http/op")
			}
		})
	}
}

type velocityInputMode struct {
	name               string
	local              bool
	dualIngress        bool
	ownerHint          bool
	guarded            bool
	coldGuardHint      bool
	conditionedStrikes bool
	observeResponse    func(*http.Request, *http.Response)
}

type profileHintTestTransport struct {
	http.RoundTripper
	hideHint        bool
	observeResponse func(*http.Request, *http.Response)
}

func (t profileHintTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	response, err := t.RoundTripper.RoundTrip(req)
	if err == nil {
		if t.hideHint && req.URL.Path == mesh.ProfileEntityPath {
			response.Header.Del(mesh.OwnerEndpointHintHeader)
		}
		if t.observeResponse != nil {
			t.observeResponse(req, response)
		}
	}
	return response, err
}

func durableMMOInputFixture(tb testing.TB, ctx context.Context, kv authoritykv.Store, local bool) (*mmo.Game, foundation.EntityID, *controlledHandoff) {
	tb.Helper()
	return durableMMOInputFixtureMode(tb, ctx, kv, velocityInputMode{local: local})
}

func durableMMOInputFixtureMode(tb testing.TB, ctx context.Context, kv authoritykv.Store, mode velocityInputMode) (*mmo.Game, foundation.EntityID, *controlledHandoff) {
	tb.Helper()
	fixture := newControlledHandoff(tb, ctx, kv, 1, false)
	for _, node := range fixture.nodes {
		node.config.ClientToken = "controlled-input"
	}
	ingress := fixture.nodes[0]
	endpoints := []string{ingress.member.Endpoint}
	client := ingress.http
	if mode.dualIngress {
		endpoints = append(endpoints, fixture.nodes[1].member.Endpoint)
		configured := *client
		configured.Transport = profileHintTestTransport{
			RoundTripper: client.Transport, hideHint: !mode.ownerHint, observeResponse: mode.observeResponse,
		}
		client = &configured
	}
	runtime, err := profilemesh.New(ingress.config, endpoints, client)
	if err != nil {
		tb.Fatal(err)
	}
	var gameRuntime profile.Runtime = runtime
	if !mode.guarded {
		// Keep the historic benchmark and fixtures on their original
		// View+Apply entry point.
		gameRuntime = struct{ profile.Runtime }{runtime}
	}
	gameConfig := mmo.DefaultConfig()
	gameConfig.RequireConditionedStrikes = mode.conditionedStrikes
	game, err := mmo.New(gameRuntime, gameConfig)
	if err != nil {
		tb.Fatal(err)
	}
	x := 1.0
	if mode.local {
		x = -1
	}
	player, err := game.Join(ctx, profile.JoinRequest{Name: "input-bench", Position: foundation.Vec2{X: x}})
	if err != nil {
		tb.Fatal(err)
	}
	if mode.guarded && !mode.coldGuardHint {
		if _, err := runtime.View(ctx, player); err != nil {
			tb.Fatal(err)
		}
	}
	return game, player, fixture
}
