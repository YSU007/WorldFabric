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
	"distributed_world_engine/protocol/mesh"
)

func TestNativeCellCadencesFollowAuthorityAfterHandoff(t *testing.T) {
	const (
		fallback = 125 * time.Millisecond
		westTick = 250 * time.Millisecond
		eastTick = time.Second
	)
	c, westOps := startHybridCadenceCluster(t, fallback, fallback, func(config *mesh.Config) {
		config.CellCadences = map[foundation.CellID]mesh.CellCadence{
			"west": {TickInterval: westTick, HybridEventInterval: time.Second},
			"east": {TickInterval: eastTick, HybridEventInterval: 250 * time.Millisecond},
		}
	})
	eastMetricsAddress := authorityAddresses(t, 1)[0]
	c.eastProcess.stop()
	c.eastProcess = c.startWorkerAtStore("east-hybrid-cell-cadence", "east", c.store, "-ops-listen", eastMetricsAddress)
	eastOps := "http://" + eastMetricsAddress

	runtime, action := hybridCadenceProfiles(t, c)
	store := geometryAuthorityStore(c)
	start := foundation.Vec2{X: -1.5, Y: -2}
	player, err := action.Join(c.ctx, profile.JoinRequest{Name: "per-Cell cadence mover", Position: start})
	if err != nil {
		t.Fatal(err)
	}
	patch := haCommand(player, "", "handoff-event", "pending").Command
	effect := haCommand(player, "", "handoff-event", "applied").Command
	deadline := time.Now().UTC().Add(6 * time.Second)
	if err := runtime.SubmitPlan(c.ctx, simulation.Plan{
		ID: "carry-cadence-timer", Group: "cadence", Command: patch,
		Timers: []simulation.TimedCommand{{At: deadline, Command: effect}},
	}); err != nil {
		t.Fatal(err)
	}
	planted := failoverRecord(t, c.ctx, store, player)
	requireAuthority(t, planted.Authority, player, "west", 1)
	if planted.State.Position != start || len(planted.Timers) != 1 || !planted.Timers[0].At.Equal(deadline) {
		t.Fatalf("expected a western mover with one durable timer: %+v", planted)
	}
	westBefore, err := scrapeHybridCadences(c.ctx, c.client, westOps)
	if err != nil {
		t.Fatal(err)
	}
	eastBefore, err := scrapeHybridCadences(c.ctx, c.client, eastOps)
	if err != nil {
		t.Fatal(err)
	}

	velocity := foundation.Vec2{X: 4}
	if err := action.Input(c.ctx, player, profile.InputRequest{ID: "pace-across-cell-cadences", Velocity: velocity}); err != nil {
		t.Fatal(err)
	}
	// Two 250 ms steps from X=-1.5 at velocity 4 cross west's edge at
	// X=0.5. The migration snapshot retains the exact crossing sample.
	crossing := foundation.Vec2{X: .5, Y: start.Y}
	var moved authority.Record
	waitFor(t, c.ctx, "the same entity reached a new east authority", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, player)
		if err != nil {
			return err
		}
		if row.Authority.Node != "east" || row.Migration == nil {
			return fmt.Errorf("still awaiting east handoff: %+v", row.Authority)
		}
		moved = row
		return nil
	})
	requireAuthority(t, moved.Authority, player, "east", planted.Authority.Epoch+1)
	destination := moved.Migration.Destination
	if moved.Authority.Cell != "east" || moved.Fencing == "" || moved.Fencing == planted.Fencing ||
		moved.Migration.TargetFencing != moved.Fencing {
		t.Fatalf("move did not commit a new east fencing token: %+v", moved)
	}
	if destination.Position != crossing || destination.ViewVersion != planted.State.ViewVersion+2 ||
		destination.Velocity != velocity || !reflect.DeepEqual(moved.Timers, planted.Timers) {
		t.Logf("persisted handoff position/version %v/%d, want %v/%d",
			destination.Position, destination.ViewVersion, crossing, planted.State.ViewVersion+2)
		t.Fatalf("handoff lost west's two motion steps or the persistent timer: %+v", moved)
	}
	waitFor(t, c.ctx, "east motion advances in one-second steps after handoff", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, player)
		if err != nil {
			return err
		}
		if row.State.ViewVersion <= destination.ViewVersion {
			return fmt.Errorf("not yet past handoff version %d", destination.ViewVersion)
		}
		steps := row.State.ViewVersion - destination.ViewVersion
		want := foundation.Vec2{X: destination.Position.X + float64(steps)*velocity.X*eastTick.Seconds(), Y: start.Y}
		if row.State.Position != want || row.State.Velocity != velocity ||
			row.Authority != moved.Authority || row.Fencing != moved.Fencing ||
			!reflect.DeepEqual(row.Timers, planted.Timers) {
			t.Fatalf("east did not integrate %d steps at %v: got %+v, expected position %v", steps, eastTick, row, want)
		}
		return nil
	})
	if err := action.Input(c.ctx, player, profile.InputRequest{ID: "park-on-east-cadence"}); err != nil {
		t.Fatal(err)
	}
	parked := failoverRecord(t, c.ctx, store, player)
	if parked.Authority != moved.Authority || parked.Fencing != moved.Fencing ||
		parked.State.Velocity != (foundation.Vec2{}) || !reflect.DeepEqual(parked.Timers, planted.Timers) {
		t.Fatalf("parked mover did not keep the target authority and pending timer: %+v", parked)
	}

	var westTicks, westPolls, eastTicks, eastPolls uint64
	waitFor(t, c.ctx, "east and west have different motion and event schedules", func(ctx context.Context) error {
		west, err := scrapeHybridCadences(ctx, c.client, westOps)
		if err != nil {
			return err
		}
		east, err := scrapeHybridCadences(ctx, c.client, eastOps)
		if err != nil {
			return err
		}
		if west.reportsCombined || east.reportsCombined || west.ticks < westBefore.ticks ||
			west.events < westBefore.events || east.ticks < eastBefore.ticks || east.events < eastBefore.events {
			t.Fatalf("cadence counters reset or unexpectedly included coalesced passes: west=%+v east=%+v", west, east)
		}
		westTicks, westPolls = west.ticks-westBefore.ticks, west.events-westBefore.events
		eastTicks, eastPolls = east.ticks-eastBefore.ticks, east.events-eastBefore.events
		// Use ratios and a multi-period window so scrape phases and a delayed
		// deadline do not affect the identity of either faster cadence.
		if westPolls < 2 || eastTicks < 2 || westTicks < 2*westPolls || eastPolls < 2*eastTicks ||
			westTicks < 2*eastTicks || eastPolls < 2*westPolls {
			return fmt.Errorf("west ticks/polls=%d/%d and east ticks/polls=%d/%d", westTicks, westPolls, eastTicks, eastPolls)
		}
		return nil
	})

	var settled authority.Record
	waitFor(t, c.ctx, "east settles the migrated persistent timer", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, player)
		if err != nil {
			return err
		}
		if len(row.Timers) != 0 || string(row.State.Components["handoff-event"].Data) != "applied" {
			return fmt.Errorf("awaiting timer settlement on east: %+v", row)
		}
		if time.Now().Before(deadline) || row.Authority != parked.Authority || row.Fencing != parked.Fencing ||
			row.State.Position != parked.State.Position || row.State.ViewVersion != parked.State.ViewVersion+1 {
			t.Fatalf("persistent event settled early or without the parked east authority: %+v", row)
		}
		settled = row
		return nil
	})
	verifyCadenceEvent(t, c.ctx, store, parked, settled)
	requireGeometryStaleWriter(t, c, c.west, planted, "retired-west-cell-cadence")
	t.Logf("west ticks/polls %d/%d, east ticks/polls %d/%d; verified west and east motion steps and one east timer receipt",
		westTicks, westPolls, eastTicks, eastPolls)
}
