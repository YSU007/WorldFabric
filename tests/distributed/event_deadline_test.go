package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGDeadlineIndexUpholdsTimerAndInventoryAcrossUpgrade(t *testing.T) {
	testNativeSLGDeadlineIndexAndProjection(t, false)
}

func TestNativeSLGDeadlinePagedProjectionAndTargetFinalizeWithCatchup(t *testing.T) {
	testNativeSLGDeadlineIndexAndProjection(t, true)
}

func testNativeSLGDeadlineIndexAndProjection(t *testing.T, pages bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.EventWorkMarkerDelta, config.EventWorkMarkerWatch = true, true
		config.EventTimerWorkCache, config.EventSettledWorkCache = true, true
		config.DurableEventTimerTransfer = true
	})
	store := geometryAuthorityStore(c)
	city := failoverRecord(t, c.ctx, store, c.spawn(c.west, "city-before-deadline-index", -8).Entity)
	troop := failoverRecord(t, c.ctx, store, c.spawn(c.west, "troop-before-deadline-index", -2).Entity)
	goal := foundation.Vec2{X: 2, Y: 2}
	timer := authority.Timer{
		Group: "march", ID: "arrival", At: time.Now().UTC().Add(7 * time.Second),
		Command: entity.Command{
			Target: troop.Authority.Entity, Kind: entity.MoveAndSetComponent, Vector: goal, Key: "march",
			Component: entity.Component{Public: true, Data: []byte("arrived")},
		},
	}
	old := mesh.Identity{Node: troop.Authority.Node, Incarnation: troop.Authority.Incarnation}
	planned, err := store.Commit(c.ctx, old, troop, authority.Update{State: troop.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureEventDeadlineWorkIndex(c.ctx, 0); !errors.Is(err, authority.ErrWorkIndexOnline) {
		t.Fatalf("V4 online upgrade unexpectedly succeeded: %v", err)
	}
	c.westProcess.stop()
	c.eastProcess.stop()
	for _, node := range []foundation.NodeID{"west", "east"} {
		member, err := store.Member(c.ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Detach(c.ctx, mesh.Identity{Node: node, Incarnation: member.Incarnation}); err != nil {
			t.Fatal(err)
		}
	}
	c.config.EventDeadlineWorkIndex = true
	c.config.EventDeadlinePagedProjection = pages
	c.config.DurableEventTimerTargetFinalize = pages
	c.config.DurableEventTimerTopologyHint = pages
	c.config.WorkerTickCatchup = pages
	raw, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	addresses := authorityAddresses(t, 3)
	address := addresses[0]
	c.westProcess = c.startWorkerAtStore("west-deadline-index", "west", c.store, "-ops-listen", address, "-management-listen", addresses[1])
	c.eastProcess = c.startWorkerAtStore("east-deadline-index", "east", c.store, "-management-listen", addresses[2])
	ops := "http://" + address
	var recovered authority.Record
	waitFor(t, c.ctx, "V5 inventory recovers the timerless city and original future timer", func(ctx context.Context) error {
		cityNow, err := store.GetActive(ctx, city.Authority.Entity)
		if err != nil {
			return err
		}
		if cityNow.Authority.Incarnation == old.Incarnation || cityNow.Authority.Epoch != city.Authority.Epoch+1 ||
			cityNow.Fencing == city.Fencing || !reflect.DeepEqual(cityNow.State, city.State) {
			return fmt.Errorf("timerless inventory row has not recovered: %+v", cityNow)
		}
		row, err := store.GetActive(ctx, troop.Authority.Entity)
		if err != nil {
			return err
		}
		if row.Authority.Incarnation != cityNow.Authority.Incarnation || row.Authority.Epoch != planned.Authority.Epoch+1 ||
			row.Fencing == planned.Fencing || !reflect.DeepEqual(row.Timers, planned.Timers) {
			return fmt.Errorf("deadline changed during incarnation recovery: %+v", row)
		}
		recovered = row
		return nil
	})
	assertTimerHandoffWriterFenced(t, c.ctx, store, planned)
	assertTimerHandoffWriterFenced(t, c.ctx, store, city)
	var sourceFeed mesh.ReplicaRequest
	if pages {
		topology, err := store.Topology(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		sourceFeed = mesh.ReplicaRequest{Bounds: topology.Bounds, TopologyVersion: topology.Version}
		waitFor(t, c.ctx, "source replica feed includes the troop before the deadline", func(ctx context.Context) error {
			var frame mesh.ReplicaFrame
			if err := mesh.Call(ctx, c.client, c.west, "/internal/v1/replica", c.config.Secret, sourceFeed, &frame); err != nil {
				return err
			}
			if !frame.Reset || frame.Generation != recovered.Authority.Incarnation ||
				!slices.ContainsFunc(frame.Changes, func(change mesh.ReplicaChange) bool {
					return change.ID == troop.Authority.Entity && change.Replica != nil && change.Replica.Epoch == recovered.Authority.Epoch
				}) {
				return fmt.Errorf("awaiting projected troop at the recovered epoch: %+v", frame)
			}
			sourceFeed.Generation, sourceFeed.After = frame.Generation, frame.Sequence
			return nil
		})
	}
	arrived := awaitHybridHandoff(t, c, store, recovered, goal)
	var dueCount, fullCount, acknowledged uint64
	waitFor(t, c.ctx, "source exports sparse scheduling and independent projection proof", func(ctx context.Context) error {
		var err error
		if dueCount, err = nativeMotionStat(ctx, c.client, ops, `dwe_world_work_tick_deadline_index_total{kind="deadline_rows"}`); err != nil || dueCount == 0 {
			return fmt.Errorf("deadline candidates: %d %v", dueCount, err)
		}
		if fullCount, err = nativeMotionStat(ctx, c.client, ops, `dwe_world_work_tick_deadline_index_total{kind="projection_success"}`); err != nil || fullCount == 0 {
			return fmt.Errorf("complete projection publishes: %d %v", fullCount, err)
		}
		if acknowledged, err = nativeMotionStat(ctx, c.client, ops, "dwe_world_event_timer_settlement_delay_seconds_count"); err != nil || acknowledged != 1 {
			return fmt.Errorf("acknowledged due timer: %d %v", acknowledged, err)
		}
		return nil
	})
	if pages {
		if !arrived.Migration.TimerTargetFinalize || arrived.Migration.Stage != authority.Committed {
			t.Fatalf("paged arrival did not commit on the delegated target: %+v", arrived.Migration)
		}
		target, err := v1.NewClient("http://"+addresses[2], c.client)
		if err != nil {
			t.Fatal(err)
		}
		revision := managedSpatialCrossing(t, c, target, store, "east", arrived)
		requireHandoffActivation(c, target, arrived, "target_timer_finalize")
		requireStudioHandoffCounters(t, c, target, "east", 1, 0)
		fired, err := target.Events(c.ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space,
			Worker: "east", Entity: troop.Authority.Entity, MigrationID: arrived.Migration.ID, Type: "timer.fired"})
		if err != nil || len(fired.Events) != 1 {
			t.Fatalf("missing timer event correlated to the crossing: %+v %v", fired, err)
		}
		completion, ok := fired.Events[0].Payload.(map[string]any)
		if !ok || completion["timerId"] != timer.ID || completion["group"] != timer.Group ||
			completion["revision"] != strconv.FormatInt(revision, 10) {
			t.Fatalf("timer and spatial events did not share the persisted arrival: %+v", fired.Events[0])
		}
		t.Logf("target emitted the timer and spatial crossing at revision %d", revision)
		// The sparse tick and the full inventory refresh can each publish the
		// departure first. Either must retire the troop in the live replica feed.
		waitFor(t, c.ctx, "source publishes the delegated departure in its replica stream", func(ctx context.Context) error {
			var frame mesh.ReplicaFrame
			if err := mesh.Call(ctx, c.client, c.west, "/internal/v1/replica", c.config.Secret, sourceFeed, &frame); err != nil {
				return err
			}
			if frame.Reset || frame.Generation != sourceFeed.Generation || frame.Base != sourceFeed.After ||
				!slices.ContainsFunc(frame.Changes, func(change mesh.ReplicaChange) bool {
					return change.ID == troop.Authority.Entity && change.Replica == nil
				}) {
				return fmt.Errorf("awaiting troop removal in the same source replica stream: %+v", frame)
			}
			t.Logf("source published the troop removal at feed sequence %d", frame.Sequence)
			return nil
		})
		waitFor(t, c.ctx, "source confirms target finalization with bounded Tick catch-up", func(ctx context.Context) error {
			const confirmed = `dwe_world_timer_target_finalize_total{kind="confirmed"}`
			const saved = `dwe_world_timer_topology_hint_total{kind="avoided_reads"}`
			const retained = "dwe_world_tick_catchup_max_retained"
			const patches = `dwe_world_event_projection_patch_total{kind="publications"}`
			stats, err := nativeMotionStats(ctx, c.client, ops, confirmed, saved, retained, patches)
			if err != nil {
				return err
			}
			if stats[confirmed] != 1 || stats[saved] != 1 || stats[retained] != 2 {
				return fmt.Errorf("target confirmations=%d, avoided topology reads=%d, catch-up bound=%d",
					stats[confirmed], stats[saved], stats[retained])
			}
			t.Logf("source observed %d sparse page patch publications", stats[patches])
			return nil
		})
	}
	if len(arrived.Timers) != 0 {
		t.Fatalf("canonical settlement retained the consumed deadline: %+v", arrived.Timers)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	receipts := 0
	_, err = store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity != troop.Authority.Entity || entry.ID != key.ID {
			return nil
		}
		if entry.Owner != arrived.Authority.Node || entry.Epoch != arrived.Authority.Epoch ||
			entry.Version != arrived.State.Version || entry.Outcome != authority.Applied || !reflect.DeepEqual(entry.Effect, &timer.Command) {
			return fmt.Errorf("wrong acknowledged timer settlement: %+v", entry)
		}
		receipts++
		return nil
	})
	if err != nil || receipts != 1 {
		t.Fatalf("expected one replayable timer outcome, got %d: %v", receipts, err)
	}
	t.Logf("V5 recovered timerless and scheduled rows, used %d due candidates and %d complete inventory refreshes, and acknowledged %d canonical cross-cell settlement", dueCount, fullCount, acknowledged)
	if pages {
		runStudioHandoffBrowser(c, addresses[1:], troop.Authority.Entity, store, true, timer.ID)
	}
}
