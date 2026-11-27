package meshnode

import (
	"context"
	"errors"
	"strconv"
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

func BenchmarkDurableMMOVelocityInput(b *testing.B) {
	for _, mode := range []struct {
		name  string
		local bool
	}{{name: "local", local: true}, {name: "remote"}} {
		b.Run(mode.name, func(b *testing.B) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			b.StopTimer()
			kv, kvRequests := controlledHandoffBackend(b)
			game, player, fixture := durableMMOInputFixture(b, ctx, kv, mode.local)
			var measuredKV, measuredWorker uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				request := profile.InputRequest{
					ID: strconv.Itoa(i), Velocity: foundation.Vec2{X: 1 - float64(2*(i%2))},
				}
				kvBefore, workerBefore := kvRequests.Load(), fixture.peerRequests.Load()
				b.StartTimer()
				err := game.Input(ctx, player, request)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				measuredKV += kvRequests.Load() - kvBefore
				measuredWorker += fixture.peerRequests.Load() - workerBefore
				// Each distinct input has a receipt. Retain only the fixed
				// cohort and prune this fixture's receipt outside the timer.
				fixture.prune(b, ctx, fixture.prefix+"receipts/", 1)
			}
			final, err := fixture.nodes[0].store.Get(ctx, player)
			if err != nil || final.State.Version != foundation.Version(b.N)+1 || final.State.ViewVersion != 1 {
				b.Fatalf("canonical velocity = %+v err=%v", final, err)
			}
			b.ReportMetric(float64(measuredWorker)/float64(b.N), "worker_http/op")
			if _, native := kv.(*authoritykv.Etcd); native {
				b.ReportMetric(float64(measuredKV)/float64(b.N), "kv_http/op")
			}
		})
	}
}

func durableMMOInputFixture(tb testing.TB, ctx context.Context, kv authoritykv.Store, local bool) (*mmo.Game, foundation.EntityID, *controlledHandoff) {
	tb.Helper()
	fixture := newControlledHandoff(tb, ctx, kv, 1, false)
	for _, node := range fixture.nodes {
		node.config.ClientToken = "controlled-input"
	}
	ingress := fixture.nodes[0]
	runtime, err := profilemesh.New(ingress.config, []string{ingress.member.Endpoint}, ingress.http)
	if err != nil {
		tb.Fatal(err)
	}
	game, err := mmo.New(runtime, mmo.DefaultConfig())
	if err != nil {
		tb.Fatal(err)
	}
	x := 1.0
	if local {
		x = -1
	}
	player, err := game.Join(ctx, profile.JoinRequest{Name: "input-bench", Position: foundation.Vec2{X: x}})
	if err != nil {
		tb.Fatal(err)
	}
	return game, player, fixture
}
