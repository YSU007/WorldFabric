package distributed_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

const (
	hybridMotionTicks = "dwe_world_ticks_total"
	hybridEventPolls  = "dwe_world_event_polls_total"
)

func TestNativeHybridEventPollHandoffBeforeFirstMotionTick(t *testing.T) {
	c, ops := startHybridCadenceCluster(t, 4*time.Second, 50*time.Millisecond)
	runtime, action := hybridCadenceProfiles(t, c)
	store := geometryAuthorityStore(c)
	start := foundation.Vec2{X: -2, Y: -2}
	player, err := action.Join(c.ctx, profile.JoinRequest{Name: "paced MMO walker", Position: start})
	if err != nil {
		t.Fatal(err)
	}
	beforePlayer := failoverRecord(t, c.ctx, store, player)
	if err := action.Input(c.ctx, player, profile.InputRequest{ID: "pace-east", Velocity: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	pendingPlayer := failoverRecord(t, c.ctx, store, player)
	if pendingPlayer.Authority != beforePlayer.Authority || pendingPlayer.State.Position != start ||
		pendingPlayer.State.Velocity != (foundation.Vec2{X: 1}) {
		t.Fatalf("MMO input did not persist before first Tick: %+v", pendingPlayer)
	}
	conf := slg.DefaultConfig()
	conf.Bounds, conf.ChunkSize = c.config.Bounds, c.config.ChunkSize
	strategy, err := slg.New(runtime, conf)
	if err != nil {
		t.Fatal(err)
	}
	const alliance = "blue"
	troop, err := strategy.AddTroop(c.ctx, alliance, "fast event", foundation.Vec2{X: -2, Y: 2}, 20)
	if err != nil {
		t.Fatal(err)
	}
	goal := foundation.Vec2{X: 1, Y: 2}
	if err := strategy.March(c.ctx, alliance, slg.MarchRequest{
		ID: "arrive-before-motion", Troop: troop, Speed: 4, Waypoints: []foundation.Vec2{goal},
	}); err != nil {
		t.Fatal(err)
	}
	pendingTroop := failoverRecord(t, c.ctx, store, troop)
	if pendingTroop.Authority.Node != "west" || len(pendingTroop.Timers) != 1 {
		t.Fatalf("arrival deadline missing under source authority: %+v", pendingTroop)
	}

	sent := awaitHybridHandoff(t, c, store, pendingTroop, goal)
	arrived, err := strategy.Troop(c.ctx, alliance, troop)
	if err != nil || arrived.Status != slg.Arrived || arrived.StoredPosition != goal || len(sent.Timers) != 0 {
		t.Fatalf("event-poll transfer did not commit final SLG arrival: %+v, %v", arrived, err)
	}
	still := failoverRecord(t, c.ctx, store, player)
	if !reflect.DeepEqual(still, pendingPlayer) || c.eastProxy.batchReadyCalls.Load() != 0 {
		t.Fatalf("event polling advanced motion or used the velocity batch: %+v", still)
	}
	ticks := cadenceCounter(t, c, ops, hybridMotionTicks)
	polls := cadenceCounter(t, c, ops, hybridEventPolls)
	if ticks != 0 || polls < 2 {
		t.Fatalf("arrival requires multiple event-only polls and zero motion ticks: polls=%d ticks=%d", polls, ticks)
	}
	requireGeometryStaleWriter(t, c, c.west, pendingTroop, "fast-cadence-retired-troop")
	event := verifyCadenceEvent(t, c.ctx, store, pendingTroop, sent)

	// At the first motion Tick the player's one-step destination is exact:
	// X=-2 plus four seconds at one unit per second yields X=2.
	moved := awaitHybridHandoff(t, c, store, pendingPlayer, foundation.Vec2{X: 2, Y: -2})
	waitFor(t, c.ctx, "first motion tick counted once", func(ctx context.Context) error {
		ticks, err := nativeMotionStat(ctx, c.client, ops, hybridMotionTicks)
		if err != nil || ticks == 0 {
			return fmt.Errorf("motion tick not counted: %v", err)
		}
		if ticks != 1 || c.eastProxy.batchReadyCalls.Load() != 1 {
			t.Fatalf("expected one motion Tick and one batched Ready: ticks=%d batch=%d", ticks, c.eastProxy.batchReadyCalls.Load())
		}
		return nil
	})
	if moved.Migration.Destination.ViewVersion != pendingPlayer.State.ViewVersion+1 ||
		moved.Migration.Destination.Velocity != pendingPlayer.State.Velocity || sent.State.ViewVersion != event.ViewVersion {
		t.Fatalf("motion handoff or arrival advanced more than once: mover=%+v event=%+v", moved.Migration.Destination, event)
	}
	requireGeometryStaleWriter(t, c, c.west, pendingPlayer, "fast-cadence-retired-mover")
	t.Logf("SLG scalar handoff completed after %d event polls and %d motion ticks; later the first motion Tick handed off MMO in one step", polls, ticks)
}

func TestNativeHybridMotionWaitsOnlyForItsOwnDueEvent(t *testing.T) {
	c, ops := startHybridCadenceCluster(t, 125*time.Millisecond, 3*time.Second)
	runtime, action := hybridCadenceProfiles(t, c)
	store := geometryAuthorityStore(c)
	blockedAt := foundation.Vec2{X: -16, Y: -2}
	blocked, err := action.Join(c.ctx, profile.JoinRequest{Name: "mover with overdue event", Position: blockedAt})
	if err != nil {
		t.Fatal(err)
	}
	freeAt := foundation.Vec2{X: -16, Y: 2}
	free, err := action.Join(c.ctx, profile.JoinRequest{Name: "independent mover", Position: freeAt})
	if err != nil {
		t.Fatal(err)
	}
	patch := haCommand(blocked, "", "event-order", "pending").Command
	effect := haCommand(blocked, "", "event-order", "applied").Command
	if err := runtime.SubmitPlan(c.ctx, simulation.Plan{
		ID: "slow-event-cadence", Group: "cadence", Command: patch,
		Timers: []simulation.TimedCommand{{At: time.Now().UTC().Add(-time.Second), Command: effect}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, player := range []foundation.EntityID{blocked, free} {
		if err := action.Input(c.ctx, player, profile.InputRequest{ID: "slow-cadence-velocity", Velocity: foundation.Vec2{X: 2}}); err != nil {
			t.Fatal(err)
		}
	}
	pending := failoverRecord(t, c.ctx, store, blocked)
	if pending.State.Position != blockedAt || len(pending.Timers) != 1 ||
		!pending.HasDueTimer(time.Now()) || pending.State.Velocity != (foundation.Vec2{X: 2}) {
		t.Fatalf("fixture did not persist a moving entity with an overdue timer: %+v", pending)
	}
	waitFor(t, c.ctx, "unrelated motion steps past the blocked mover before event polling", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, free)
		if err != nil {
			return err
		}
		if row.State.Position.X < freeAt.X+.5 {
			return fmt.Errorf("unrelated mover has not integrated twice: %+v", row.State)
		}
		ticks, err := nativeMotionStat(ctx, c.client, ops, hybridMotionTicks)
		if err != nil || ticks < 2 {
			return fmt.Errorf("motion ticks not yet published: count=%d error=%v", ticks, err)
		}
		return nil
	})
	frozen := failoverRecord(t, c.ctx, store, blocked)
	ticks, polls := cadenceCounter(t, c, ops, hybridMotionTicks), cadenceCounter(t, c, ops, hybridEventPolls)
	if !reflect.DeepEqual(frozen, pending) || ticks < 2 || polls != 0 {
		t.Fatalf("due-event ordering blocked another actor or moved its owner too early: due=%+v ticks=%d polls=%d", frozen, ticks, polls)
	}
	var resumed authority.Record
	waitFor(t, c.ctx, "blocked motion resumes after its own event commits", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, blocked)
		if err != nil {
			return err
		}
		if len(row.Timers) != 0 || row.State.Position.X <= blockedAt.X || string(row.State.Components["event-order"].Data) != "applied" {
			return fmt.Errorf("waiting for event then motion: %+v", row)
		}
		counts, err := scrapeHybridCadences(ctx, c.client, ops)
		if err != nil || counts.events == 0 {
			return fmt.Errorf("waiting for the finished pass to publish its event poll: count=%d error=%v", counts.events, err)
		}
		if counts.reportsCombined {
			t.Fatalf("independent cadence exposed a coalescing counter without enabling it: %+v", counts)
		}
		resumed = row
		return nil
	})
	if resumed.Authority != pending.Authority || resumed.Fencing != pending.Fencing {
		t.Fatalf("same-Cell event polling changed authority: %+v", resumed)
	}
	event := verifyCadenceEvent(t, c.ctx, store, pending, resumed)
	if event.Revision >= resumed.Revision || event.ViewVersion >= resumed.State.ViewVersion {
		t.Fatalf("durable event did not precede movement: event=%+v mover=%+v", event, resumed)
	}
	t.Logf("independent mover advanced while its neighbor retained an overdue event after %d motion ticks and %d event polls; the neighbor resumed after event settlement with no coalescing counter",
		ticks, polls)
}

func startHybridCadenceCluster(t *testing.T, tick, events time.Duration, options ...func(*mesh.Config)) (*authorityCluster, string) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.Hybrid
		config.TickInterval, config.HybridEventInterval = tick, events
		config.DurableHandoffBatch = true
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.FusedWorkTickRead = true
		config.RevisionHintedWorkRead = true
		for _, configure := range options {
			configure(config)
		}
	})
	ops := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-hybrid-cadence", "west", c.store, "-ops-listen", ops)
	return c, "http://" + ops
}

func hybridCadenceProfiles(t *testing.T, c *authorityCluster) (*profilemesh.Runtime, *mmo.Game) {
	t.Helper()
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	conf := mmo.DefaultConfig()
	conf.Bounds, conf.TickInterval = c.config.Bounds, c.config.TickInterval
	action, err := mmo.New(runtime, conf)
	if err != nil {
		t.Fatal(err)
	}
	return runtime, action
}

func cadenceCounter(t *testing.T, c *authorityCluster, endpoint, metric string) uint64 {
	t.Helper()
	value, err := nativeMotionStat(c.ctx, c.client, endpoint, metric)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func verifyCadenceEvent(t *testing.T, ctx context.Context, store *authority.Store, pending, after authority.Record) authority.JournalEntry {
	t.Helper()
	timer := pending.Timers[0]
	var found authority.JournalEntry
	_, err := store.ReplayJournal(ctx, pending.Revision, func(entry authority.JournalEntry) error {
		if entry.Entity != pending.Authority.Entity || !reflect.DeepEqual(entry.Effect, &timer.Command) {
			return nil
		}
		if found.ID != "" || entry.ID != "fire-plan:"+timer.Group+":"+timer.ID || entry.Outcome != authority.Applied ||
			entry.Owner != after.Authority.Node || entry.Epoch != after.Authority.Epoch ||
			entry.ViewVersion != pending.State.ViewVersion+1 {
			return fmt.Errorf("invalid or duplicated event receipt: %+v", entry)
		}
		found = entry
		return nil
	})
	if err != nil || found.ID == "" {
		t.Fatalf("expected exactly one matching timer receipt, got %+v: %v", found, err)
	}
	return found
}
