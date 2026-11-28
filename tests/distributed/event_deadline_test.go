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

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGDeadlineIndexUpholdsTimerAndInventoryAcrossUpgrade(t *testing.T) {
	testNativeSLGDeadlineIndexUpgrade(t, 0, false)
}

func TestNativeSLGDeadlinePipelineUpholdsTimerAndInventoryAcrossUpgrade(t *testing.T) {
	testNativeSLGDeadlineIndexUpgrade(t, 2, false)
}

func TestNativeSLGDeadlinePipelineSelectiveSkipsReservedReadyRecovery(t *testing.T) {
	testNativeSLGDeadlineIndexUpgrade(t, 2, true)
}

func testNativeSLGDeadlineIndexUpgrade(t *testing.T, pipelineWindows int, selective bool) {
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
	c.config.EventDeadlinePipelineWindows = pipelineWindows
	c.config.EventDeadlinePipelineSelective = selective
	raw, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	c.westProcess = c.startWorkerAtStore("west-deadline-index", "west", c.store, "-ops-listen", address)
	c.eastProcess = c.startWorker("east-deadline-index", "east")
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
	if selective {
		verifyNativeSelectiveSuppression(t, c, ops)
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
	if pipelineWindows != 0 {
		waitFor(t, c.ctx, "source completed its accepted pipeline entity work", func(ctx context.Context) error {
			const family = "dwe_world_event_deadline_pipeline_total"
			accepted, err := nativeMotionStat(ctx, c.client, ops, family+`{kind="accepted_jobs"}`)
			if err != nil || accepted != 1 {
				return fmt.Errorf("accepted pipeline jobs: %d %v", accepted, err)
			}
			completed, err := nativeMotionStat(ctx, c.client, ops, family+`{kind="completed"}`)
			if err != nil || completed == 0 {
				return fmt.Errorf("completed pipeline windows: %d %v", completed, err)
			}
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
}

// Hold the Ready request before it reaches the target, so the source's
// recovery marker remains live while its unique window awaits the reply.
func verifyNativeSelectiveSuppression(t *testing.T, c *authorityCluster, ops string) {
	t.Helper()
	gate := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	c.eastProxy.holdNextReadyRequest.Store(gate)
	defer close(gate.release)
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	select {
	case <-gate.reached:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	probe, stop := context.WithTimeout(ctx, 800*time.Millisecond)
	defer stop()
	waitFor(t, probe, "coalesced source markers avoid canonical rereads before Ready", func(ctx context.Context) error {
		const metric = "dwe_world_event_deadline_pipeline_total"
		suppressed, err := nativeMotionStat(ctx, c.client, ops, metric+`{kind="canonical_rows_suppressed"}`)
		if err != nil || suppressed == 0 {
			return fmt.Errorf("suppressed canonical reads: %d %v", suppressed, err)
		}
		coalesced, err := nativeMotionStat(ctx, c.client, ops, metric+`{kind="coalesced"}`)
		if err != nil || coalesced == 0 {
			return fmt.Errorf("coalesced Ready windows: %d %v", coalesced, err)
		}
		raw, err := nativeMotionStat(ctx, c.client, ops, `dwe_world_work_tick_deadline_index_total{kind="canonical_rows"}`)
		if err != nil || raw != 1 {
			return fmt.Errorf("source re-read the reserved canonical row: %d %v", raw, err)
		}
		t.Logf("held Ready request suppressed %d canonical rereads and coalesced %d raw samples with one canonical selection", suppressed, coalesced)
		return nil
	})
}
