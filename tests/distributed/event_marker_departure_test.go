package distributed_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGArrivalProvesSourceMarkerDeparture(t *testing.T) {
	testNativeSLGArrival(t, false, false)
}

func TestNativeSLGArrivalFromTimerWorkCache(t *testing.T) {
	testNativeSLGArrival(t, true, false)
}

func TestNativeSLGArrivalFromCacheAndDirectTransfer(t *testing.T) {
	testNativeSLGArrival(t, true, true)
}

func testNativeSLGArrival(t *testing.T, timerCache, directTransfer bool) {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.EventTimerWorkCache = timerCache
		config.DurableEventTimerTransfer = directTransfer
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
		config.EventWorkMarkerDepartures = true
	})
	address := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-departure-metrics", "west", c.store, "-ops-listen", address)
	ops := "http://" + address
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
	id, err := game.AddTroop(c.ctx, "blue", "departure", foundation.Vec2{X: -2, Y: 2}, 10)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "source Tick samples the troop before crossing", func(ctx context.Context) error {
		count, err := nativeMotionStat(ctx, c.client, ops, `dwe_world_work_tick_sample_items_total{kind="marker_rows"}`)
		if err != nil || count < 1 {
			return fmt.Errorf("source work marker metric = %d: %v", count, err)
		}
		return nil
	})
	store := geometryAuthorityStore(c)
	before := failoverRecord(t, c.ctx, store, id)
	goal := foundation.Vec2{X: 2, Y: 2}
	speed := 16.0
	if timerCache {
		speed = 2
	}
	if err := game.March(c.ctx, "blue", slg.MarchRequest{
		ID: "depart-cell", Troop: id, Waypoints: []foundation.Vec2{goal}, Speed: speed,
	}); err != nil {
		t.Fatal(err)
	}
	if timerCache {
		waitFor(t, c.ctx, "source reuses the persisted timer before arrival", func(ctx context.Context) error {
			cached, err := nativeMotionStat(ctx, c.client, ops, "dwe_world_work_tick_sample_items_total{kind=\"timer_rows_reused\"}")
			if err != nil || cached == 0 {
				return fmt.Errorf("source reused timer work rows = %d: %v", cached, err)
			}
			t.Logf("source reused %d persisted timer work row(s)", cached)
			return nil
		})
	}
	after := awaitHybridHandoff(t, c, store, before, goal)
	if len(after.Timers) != 0 {
		t.Fatal("committed departure retained the fired timer")
	}
	const checks = `dwe_world_work_tick_marker_delta_total{kind="departure_checks"}`
	const absent = `dwe_world_work_tick_marker_delta_total{kind="departures_proved_absent"}`
	const fallbacks = `dwe_world_work_tick_marker_delta_total{kind="fallback_reads"}`
	waitFor(t, c.ctx, "source confirms an exact absent work marker", func(ctx context.Context) error {
		proved, err := nativeMotionStat(ctx, c.client, ops, absent)
		if err != nil || proved == 0 {
			return fmt.Errorf("source absence proof = %d: %v", proved, err)
		}
		probed, err := nativeMotionStat(ctx, c.client, ops, checks)
		if err != nil || proved > probed {
			return fmt.Errorf("source probe accounting = %d/%d: %v", proved, probed, err)
		}
		fallback, err := nativeMotionStat(ctx, c.client, ops, fallbacks)
		if err != nil || fallback != 0 {
			return fmt.Errorf("source complete inventory fallbacks = %d: %v", fallback, err)
		}
		t.Logf("durable SLG handoff retired the source marker with %d exact probe(s), %d absence(s), %d complete fallbacks",
			probed, proved, fallback)
		return nil
	})
}
