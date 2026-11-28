package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGTimerCacheUpgradeRecoversPersistedMarch(t *testing.T) {
	verifyNativeSLGEventCacheUpgrade(t, false, false)
}

func TestNativeSLGSettledCacheUpgradeRecoversPersistedMarch(t *testing.T) {
	verifyNativeSLGEventCacheUpgrade(t, true, false)
}

func TestNativeSLGWatchAfterSettledCacheUpgrade(t *testing.T) {
	verifyNativeSLGEventCacheUpgrade(t, true, true)
}

func verifyNativeSLGEventCacheUpgrade(t *testing.T, enableSettled, enableWatch bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
		config.EventTimerWorkCache = enableSettled
	})
	store := geometryAuthorityStore(c)
	var terminal authority.Record
	if enableSettled {
		initial := c.spawn(c.west, "settled-before-upgrade", -8)
		start := failoverRecord(t, c.ctx, store, initial.Entity)
		c.awaitCommand(c.west, moveRequest("v3-crossing", initial.Entity, 8))
		terminal = awaitHybridHandoff(t, c, store, start, foundation.Vec2{X: 8})
		if len(terminal.Timers) != 0 || terminal.State.Velocity != (foundation.Vec2{}) {
			t.Fatalf("V3 crossing did not settle as stationary and timerless: %+v", terminal)
		}
	}
	runtime, err := profilemesh.New(c.config, []string{c.west, c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	id, err := game.AddTroop(c.ctx, "blue", "through-upgrade", foundation.Vec2{X: -2, Y: 2}, 10)
	if err != nil {
		t.Fatal(err)
	}
	goal := foundation.Vec2{X: 2, Y: 2}
	if err := game.March(c.ctx, "blue", slg.MarchRequest{
		ID: "upgrade-march", Troop: id, Waypoints: []foundation.Vec2{goal}, Speed: 0.5,
	}); err != nil {
		t.Fatal(err)
	}
	planned := failoverRecord(t, c.ctx, store, id)
	if len(planned.Timers) != 1 || planned.Timers[0].Group == "" || !planned.Timers[0].At.After(time.Now()) {
		t.Fatalf("expected one future persisted arrival timer: %+v", planned.Timers)
	}
	ensure := store.EnsureEventTimerWorkIndex
	if enableSettled {
		ensure = store.EnsureEventSettledWorkIndex
	}
	if _, err := ensure(c.ctx, 0); !errors.Is(err, authority.ErrWorkIndexOnline) {
		t.Fatalf("online upgrade admitted: %v", err)
	}
	c.westProcess.stop()
	c.eastProcess.stop()
	if enableSettled {
		terminal = failoverRecord(t, c.ctx, store, terminal.Authority.Entity)
	}
	for _, node := range []foundation.NodeID{"west", "east"} {
		member, err := store.Member(c.ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Detach(c.ctx, mesh.Identity{Node: node, Incarnation: member.Incarnation}); err != nil {
			t.Fatal(err)
		}
	}
	c.config.EventTimerWorkCache = true
	c.config.EventSettledWorkCache = enableSettled
	c.config.EventWorkMarkerWatch = enableWatch
	raw, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	addresses := authorityAddresses(t, 2)
	c.westProcess = c.startWorkerAtStore("west-event-cache", "west", c.store, "-ops-listen", addresses[0])
	c.eastProcess = c.startWorkerAtStore("east-event-cache", "east", c.store, "-ops-listen", addresses[1])
	if enableSettled {
		if _, err := store.EnsureEventTimerWorkIndex(c.ctx, 0); !errors.Is(err, authority.ErrEventSettledIndexRequired) {
			t.Fatalf("V3 opened the V4 namespace: %v", err)
		}
		member, err := store.Member(c.ctx, "east")
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AttachWithEventTimerWorkIndex(c.ctx, member, 0); !errors.Is(err, authority.ErrEventSettledIndexRequired) {
			t.Fatalf("V3 capability was admitted in the V4 namespace: %v", err)
		}
	} else if _, err := store.EnsureRevisionedWorkIndex(c.ctx); !errors.Is(err, authority.ErrEventTimerIndexRequired) {
		t.Fatalf("V2 opened the V3 namespace: %v", err)
	}
	var recovered authority.Record
	waitFor(t, c.ctx, "new west worker recovers and caches the original timer", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, id)
		if err != nil {
			return err
		}
		if row.Authority.Node != planned.Authority.Node || row.Authority.Incarnation == planned.Authority.Incarnation ||
			row.Authority.Epoch != planned.Authority.Epoch+1 || row.Fencing == planned.Fencing ||
			!reflect.DeepEqual(row.Timers, planned.Timers) {
			return fmt.Errorf("recovered timer has wrong owner, epoch or deadline")
		}
		const metric = "dwe_world_work_tick_sample_items_total{kind=\"timer_rows_reused\"}"
		reused, err := nativeMotionStat(ctx, c.client, "http://"+addresses[0], metric)
		if err != nil || reused == 0 {
			return fmt.Errorf("reused timer rows = %d: %v", reused, err)
		}
		recovered = row
		return nil
	})
	assertTimerHandoffWriterFenced(t, c.ctx, store, planned)
	timer := planned.Timers[0]
	if enableSettled {
		waitFor(t, c.ctx, "new east worker recovers and reuses the V3 terminal row", func(ctx context.Context) error {
			row, err := store.GetActive(ctx, terminal.Authority.Entity)
			if err != nil {
				return err
			}
			if row.Authority.Node != terminal.Authority.Node || row.Authority.Cell != terminal.Authority.Cell ||
				row.Authority.Incarnation == terminal.Authority.Incarnation || row.Authority.Epoch != terminal.Authority.Epoch+1 ||
				row.Fencing == "" || row.Fencing == terminal.Fencing || !reflect.DeepEqual(row.State, terminal.State) ||
				len(row.Timers) != 0 || row.Migration == nil || row.Migration.ID != terminal.Migration.ID ||
				(row.Migration.Stage != authority.Committed && row.Migration.Stage != authority.Forwarding) {
				return fmt.Errorf("terminal row has not recovered under a fenced new owner: %+v", row)
			}
			const metric = "dwe_world_work_tick_sample_items_total{kind=\"settled_rows_reused\"}"
			reused, err := nativeMotionStat(ctx, c.client, "http://"+addresses[1], metric)
			if err != nil || reused == 0 {
				return fmt.Errorf("reused settled rows = %d: %v", reused, err)
			}
			return nil
		})
		if !time.Now().Before(timer.At) {
			t.Fatal("settled cache reuse was not demonstrated before the independent arrival could create a second terminal row")
		}
		assertTimerHandoffWriterFenced(t, c.ctx, store, terminal)
		t.Log("V4 recovered the V3 terminal migration and reused its fenced stationary row")
	}
	arrived := awaitHybridHandoff(t, c, store, recovered, goal)
	if enableWatch {
		waitFor(t, c.ctx, "V4 source Watch observes the recovered timer's committed departure", func(ctx context.Context) error {
			const metric = "dwe_world_work_tick_marker_watch_total{kind=\"deletes\"}"
			count, err := nativeMotionStat(ctx, c.client, "http://"+addresses[0], metric)
			if err != nil || count == 0 {
				return fmt.Errorf("V4 source watched deletions = %d: %v", count, err)
			}
			t.Logf("V4 watched source departure after recovering the pre-upgrade timer: %d", count)
			return nil
		})
	}
	receiptID := "fire-plan:" + timer.Group + ":" + timer.ID
	receipts := 0
	_, err = store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		sameEffect := reflect.DeepEqual(entry.Effect, &timer.Command)
		if entry.Entity != id || (entry.ID != receiptID && !sameEffect) {
			return nil
		}
		if entry.ID != receiptID || !sameEffect || entry.Outcome != authority.Applied ||
			entry.Owner != arrived.Authority.Node || entry.Epoch != arrived.Authority.Epoch ||
			entry.Version != arrived.State.Version || entry.ViewVersion != arrived.State.ViewVersion {
			return fmt.Errorf("arrival receipt has wrong owner, epoch or outcome: %+v", entry)
		}
		receipts++
		return nil
	})
	if err != nil || receipts != 1 || len(arrived.Timers) != 0 {
		t.Fatalf("settlement after upgrade: receipts=%d timers=%d err=%v", receipts, len(arrived.Timers), err)
	}
	t.Log("persisted timer recovered across the cache upgrade, reused before expiry, then settled once")
}
