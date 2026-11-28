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
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
	})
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
	store := geometryAuthorityStore(c)
	planned := failoverRecord(t, c.ctx, store, id)
	if len(planned.Timers) != 1 {
		t.Fatalf("expected one persisted arrival timer: %+v", planned.Timers)
	}
	if _, err := store.EnsureEventTimerWorkIndex(c.ctx, 0); !errors.Is(err, authority.ErrWorkIndexOnline) {
		t.Fatalf("online upgrade admitted: %v", err)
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
	c.config.EventTimerWorkCache = true
	raw, err := json.Marshal(c.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	c.westProcess = c.startWorkerAtStore("west-timer-cache", "west", c.store, "-ops-listen", address)
	c.eastProcess = c.startWorker("east-timer-cache", "east")
	if _, err := store.EnsureRevisionedWorkIndex(c.ctx); !errors.Is(err, authority.ErrEventTimerIndexRequired) {
		t.Fatalf("V2 reader reopened the V3 namespace: %v", err)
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
		reused, err := nativeMotionStat(ctx, c.client, "http://"+address, metric)
		if err != nil || reused == 0 {
			return fmt.Errorf("reused timer rows = %d: %v", reused, err)
		}
		recovered = row
		return nil
	})
	arrived := awaitHybridHandoff(t, c, store, recovered, goal)
	receipts := 0
	_, err = store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity != id || !reflect.DeepEqual(entry.Effect, &planned.Timers[0].Command) {
			return nil
		}
		if entry.Outcome != authority.Applied || entry.Owner != arrived.Authority.Node || entry.Epoch != arrived.Authority.Epoch {
			return fmt.Errorf("arrival receipt has wrong owner, epoch or outcome: %+v", entry)
		}
		receipts++
		return nil
	})
	if err != nil || receipts != 1 || len(arrived.Timers) != 0 {
		t.Fatalf("settlement after upgrade: receipts=%d timers=%d err=%v", receipts, len(arrived.Timers), err)
	}
	t.Log("persisted V2 timer recovered by new V3 owner, reused before expiry, then settled once")
}
