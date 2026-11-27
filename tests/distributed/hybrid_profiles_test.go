package distributed_test

import (
	"context"
	"errors"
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

func TestNativeHybridWorldRunsMMOAndSLGConcurrently(t *testing.T) {
	const tick = 250 * time.Millisecond
	c := startAuthorityCluster(t, func(conf *mesh.Config) {
		conf.TickInterval = tick
		conf.SimulationMode = simulation.Hybrid
		conf.DurableHandoffBatch = true
		conf.ScopedWorkIndex = true
		conf.RevisionedWorkIndex = true
		conf.FusedWorkTickRead = true
		conf.RevisionHintedWorkRead = true
	})
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	mmoConf := mmo.DefaultConfig()
	mmoConf.Bounds, mmoConf.TickInterval, mmoConf.AOIRadius = c.config.Bounds, tick, 40
	action, err := mmo.New(runtime, mmoConf)
	if err != nil {
		t.Fatal(err)
	}
	slgConf := slg.DefaultConfig()
	slgConf.Bounds, slgConf.ChunkSize = c.config.Bounds, c.config.ChunkSize
	strategy, err := slg.New(runtime, slgConf)
	if err != nil {
		t.Fatal(err)
	}
	const alliance = "blue"
	watcher, err := action.Join(c.ctx, profile.JoinRequest{Name: "west watcher", Position: foundation.Vec2{X: -4, Y: -2}})
	if err != nil {
		t.Fatal(err)
	}
	player, err := action.Join(c.ctx, profile.JoinRequest{Name: "eastbound player", Position: foundation.Vec2{X: -2, Y: -2}})
	if err != nil {
		t.Fatal(err)
	}
	troop, err := strategy.AddTroop(c.ctx, alliance, "Scouts", foundation.Vec2{X: -4, Y: 2}, 25)
	if err != nil {
		t.Fatal(err)
	}
	if watcher == player || watcher == troop || player == troop {
		t.Fatal("both profiles did not receive distinct IDs in the shared World")
	}
	store := geometryAuthorityStore(c)
	beforePlayer := failoverRecord(t, c.ctx, store, player)
	beforeTroop := failoverRecord(t, c.ctx, store, troop)
	requireAuthority(t, beforePlayer.Authority, player, "west", 1)
	requireAuthority(t, beforeTroop.Authority, troop, "west", 1)
	if beforePlayer.Fencing == "" || beforeTroop.Fencing == "" ||
		beforePlayer.State.Kind != mmo.KindPlayer || beforeTroop.State.Kind != slg.KindTroop {
		t.Fatal("World did not persist both real profile entities under separate fenced authorities")
	}

	boundary, destination := foundation.Vec2{Y: 2}, foundation.Vec2{X: 4, Y: 2}
	march := slg.MarchRequest{ID: "hybrid-march", Troop: troop, Speed: 2, Waypoints: []foundation.Vec2{boundary, destination}}
	if err := strategy.March(c.ctx, alliance, march); err != nil {
		t.Fatal(err)
	}
	planned := failoverRecord(t, c.ctx, store, troop)
	if planned.Authority != beforeTroop.Authority || planned.Fencing != beforeTroop.Fencing ||
		planned.State.Position != beforeTroop.State.Position || len(planned.Timers) != 2 ||
		planned.Timers[0].Command.Vector != boundary || planned.Timers[1].Command.Vector != destination {
		t.Fatalf("march did not persist two ordered deadlines under the source fence: %+v", planned)
	}
	move := profile.InputRequest{ID: "hybrid-eastbound", Velocity: foundation.Vec2{X: 4}}
	if err := action.Input(c.ctx, player, move); err != nil {
		t.Fatal(err)
	}
	crossedPlayer := awaitHybridHandoff(t, c, store, beforePlayer, foundation.Vec2{Y: -2})
	if crossedPlayer.State.Velocity != move.Velocity || c.eastProxy.batchReadyCalls.Load() != 1 {
		t.Fatalf("MMO velocity did not cross through the native Tick handoff batch: %+v", crossedPlayer)
	}
	crossedTroop := awaitHybridHandoff(t, c, store, planned, boundary)
	if crossedTroop.State.Velocity != (foundation.Vec2{}) || len(crossedTroop.Timers) != 1 ||
		!reflect.DeepEqual(crossedTroop.Timers[0], planned.Timers[1]) {
		t.Fatalf("SLG boundary timer lost the independent arrival deadline: %+v", crossedTroop)
	}
	movingAtWaypoint := failoverRecord(t, c.ctx, store, player)
	if movingAtWaypoint.State.Velocity != move.Velocity || movingAtWaypoint.Authority != crossedPlayer.Authority {
		t.Fatalf("MMO Tick motion did not remain active at the SLG boundary timer: %+v", movingAtWaypoint)
	}
	requireGeometryStaleWriter(t, c, c.west, beforePlayer, "old-hybrid-mmo-fence")
	requireGeometryStaleWriter(t, c, c.west, planned, "old-hybrid-slg-fence")

	var arrived slg.TroopState
	waitFor(t, c.ctx, "SLG arrival while MMO movement remains active", func(ctx context.Context) error {
		state, err := strategy.Troop(ctx, alliance, troop)
		if err != nil {
			return err
		}
		if state.Status != slg.Arrived || state.StoredPosition != destination || state.Position != destination || state.Units != 25 {
			return fmt.Errorf("march has not settled: %+v", state)
		}
		arrived = state
		return nil
	})
	movingAtArrival := failoverRecord(t, c.ctx, store, player)
	settled := failoverRecord(t, c.ctx, store, troop)
	if movingAtArrival.State.Velocity != move.Velocity || movingAtArrival.State.Position.X <= movingAtWaypoint.State.Position.X ||
		movingAtArrival.State.ViewVersion <= movingAtWaypoint.State.ViewVersion || movingAtArrival.Authority != crossedPlayer.Authority ||
		movingAtArrival.Fencing != crossedPlayer.Fencing {
		t.Fatalf("MMO did not continue integrating under the same east authority between SLG deadlines: %+v", movingAtArrival)
	}
	if settled.Authority != crossedTroop.Authority || settled.Fencing != crossedTroop.Fencing ||
		len(settled.Timers) != 0 || settled.State.ViewVersion != planned.State.ViewVersion+2 ||
		settled.State.ViewVersion != arrived.ViewVersion || c.eastProxy.batchReadyCalls.Load() != 1 {
		t.Fatalf("SLG timer advanced more than once or used the batched Tick transfer: %+v", settled)
	}
	if err := action.Input(c.ctx, player, profile.InputRequest{ID: "hybrid-park-player"}); err != nil {
		t.Fatal(err)
	}
	parked := failoverRecord(t, c.ctx, store, player)
	if parked.State.Velocity != (foundation.Vec2{}) || parked.Authority != crossedPlayer.Authority || parked.Fencing != crossedPlayer.Fencing {
		t.Fatalf("MMO stop from the western ingress did not reach the current owner: %+v", parked)
	}
	waitFor(t, c.ctx, "both profiles observe their exact public state across Cells", func(ctx context.Context) error {
		views, err := action.Observe(ctx, watcher, nil)
		if err != nil {
			return err
		}
		if len(views) != 2 || views[0].ID != watcher || views[1].ID != player ||
			views[1].Position != parked.State.Position || views[1].Version != parked.State.ViewVersion ||
			string(views[1].Components[mmo.NameKey]) != "eastbound player" {
			return fmt.Errorf("MMO AOI did not return the unique remote player and its observer: %+v", views)
		}
		camera := slg.Camera{Bounds: c.config.Bounds}
		scene, err := strategy.Camera(ctx, alliance, camera)
		if err != nil {
			return err
		}
		if len(scene.Entities) != 1 {
			return fmt.Errorf("SLG AOI expected only an allied troop: %+v", scene)
		}
		visible := scene.Entities[0]
		if visible.ID != troop || visible.Version != arrived.ViewVersion || visible.Position != destination ||
			string(visible.Components[slg.StatusKey]) != string(slg.Arrived) ||
			string(visible.Components[slg.UnitsKey]) != "25" || visible.Components[slg.RouteKey] != nil {
			return fmt.Errorf("SLG camera returned an invalid scene projection: %+v", visible)
		}
		other, err := strategy.Camera(ctx, "rival", camera)
		if err != nil || len(other.Entities) != 0 {
			return fmt.Errorf("rival camera received protected entities: %+v, %v", other, err)
		}
		return nil
	})

	// Recreate the strategy adapter so replay cannot use its in-memory
	// action history. Replaying the original velocity must not unpark MMO.
	reconnected, err := slg.New(runtime, slgConf)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconnected.March(c.ctx, alliance, march); err != nil {
		t.Fatal(err)
	}
	conflicting := march
	conflicting.Speed++
	if err := reconnected.March(c.ctx, alliance, conflicting); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("reused march ID with another payload returned %v", err)
	}
	if err := action.Input(c.ctx, player, move); err != nil {
		t.Fatal(err)
	}
	for _, want := range []authority.Record{settled, parked} {
		if got := failoverRecord(t, c.ctx, store, want.Authority.Entity); !reflect.DeepEqual(got, want) {
			t.Fatalf("profile replay rewrote durable state: %+v", got)
		}
	}
	assertHybridMarchReceipts(t, c.ctx, store, planned.Timers, crossedTroop, settled)
	t.Logf("MMO east position advanced from %g to %g while two SLG timer effects settled under the same Hybrid World",
		movingAtWaypoint.State.Position.X, movingAtArrival.State.Position.X)
}

func awaitHybridHandoff(t *testing.T, c *authorityCluster, store *authority.Store, old authority.Record, at foundation.Vec2) authority.Record {
	t.Helper()
	var after authority.Record
	waitFor(t, c.ctx, fmt.Sprintf("entity %d transferred to east at %v", old.Authority.Entity, at), func(ctx context.Context) error {
		row, err := store.GetActive(ctx, old.Authority.Entity)
		if err != nil {
			return err
		}
		move := row.Migration
		if row.Authority.Node != "east" || row.Authority.Cell != "east" || row.Authority.Epoch != old.Authority.Epoch+1 ||
			row.Fencing == "" || row.Fencing == old.Fencing || move == nil || move.Destination.Position != at ||
			(move.Stage != authority.Committed && move.Stage != authority.Forwarding) || move.TargetFencing != row.Fencing {
			return fmt.Errorf("waiting for committed fenced transfer: %+v", row)
		}
		after = row
		return nil
	})
	return after
}

func assertHybridMarchReceipts(t *testing.T, ctx context.Context, store *authority.Store,
	timers []authority.Timer, crossed, settled authority.Record,
) {
	t.Helper()
	rows := []authority.Record{crossed, settled}
	counts := make([]int, len(timers))
	_, err := store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity != settled.Authority.Entity {
			return nil
		}
		for i, timer := range timers {
			if !reflect.DeepEqual(entry.Effect, &timer.Command) {
				continue
			}
			counts[i]++
			row := rows[i]
			if entry.Outcome != authority.Applied || entry.Owner != row.Authority.Node || entry.Epoch != row.Authority.Epoch ||
				entry.ViewVersion != row.State.ViewVersion || counts[i] != 1 {
				return fmt.Errorf("timer has an invalid or duplicate committed receipt: %+v", entry)
			}
		}
		return nil
	})
	if err != nil || counts[0] != 1 || counts[1] != 1 {
		t.Fatalf("expected one receipt for each durable deadline, got %v: %v", counts, err)
	}
}
