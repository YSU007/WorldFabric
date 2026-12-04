package distributed_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGArrivalProvesSourceMarkerDeparture(t *testing.T) {
	testNativeSLGArrival(t, markerArrivalOptions{})
}

func TestNativeSLGArrivalFromTimerWorkCache(t *testing.T) {
	testNativeSLGArrival(t, markerArrivalOptions{timerCache: true})
}

func TestNativeSLGArrivalFromCacheAndDirectTransfer(t *testing.T) {
	testNativeSLGArrival(t, markerArrivalOptions{timerCache: true, directTransfer: true})
}

func TestNativeSLGArrivalUsesCompleteWatchInventory(t *testing.T) {
	for attempt := 1; attempt <= 3; attempt++ {
		var ran, incremental bool
		if !t.Run(fmt.Sprintf("real Watch %d", attempt), func(t *testing.T) {
			incremental = testNativeSLGArrival(t, markerArrivalOptions{timerCache: true, directTransfer: true, watch: true})
			ran = true
		}) {
			return
		}
		if !ran {
			t.Skip("distributed Watch fixture was skipped")
		}
		if incremental {
			return
		}
		// A full re-seed still has to prove a correct departure. Start a new
		// fixture only after witnessing that valid, independently checked path.
	}
	t.Fatal("no uninterrupted native Watch captured an incremental departure")
}

func TestNativeSLGCombinedEventWorkAndAnchoredPlan(t *testing.T) {
	testNativeSLGArrival(t, markerArrivalOptions{
		timerCache: true, directTransfer: true, watch: true, settledCache: true, anchoredPlan: true,
	})
}

func TestNativeSLGReadOnlyTimerActivation(t *testing.T) {
	testNativeSLGArrival(t, markerArrivalOptions{
		timerCache: true, directTransfer: true, watch: true, settledCache: true, anchoredPlan: true, readOnlyActivation: true,
	})
}

func TestNativeSLGDeadlineAndReadOnlyTimerActivation(t *testing.T) {
	testNativeSLGArrival(t, markerArrivalOptions{
		timerCache: true, directTransfer: true, watch: true, settledCache: true,
		anchoredPlan: true, readOnlyActivation: true, deadlineIndex: true,
	})
}

type markerArrivalOptions struct {
	timerCache, directTransfer, watch, settledCache, anchoredPlan, readOnlyActivation, deadlineIndex bool
}

func testNativeSLGArrival(t *testing.T, options markerArrivalOptions) bool {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.EventTimerWorkCache = options.timerCache
		config.EventSettledWorkCache = options.settledCache
		config.EventDeadlineWorkIndex = options.deadlineIndex
		config.EventAnchoredPlans = options.anchoredPlan
		config.DurableEventTimerTransfer = options.directTransfer
		config.DurableEventTimerActivation = options.readOnlyActivation
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
		config.EventWorkMarkerDepartures = true
		config.EventWorkMarkerWatch = options.watch
	})
	address := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-departure-metrics", "west", c.store, "-ops-listen", address)
	ops := "http://" + address
	var targetOps, targetManagement string
	if options.readOnlyActivation {
		addresses := authorityAddresses(t, 2)
		c.eastProcess.stop()
		c.eastProcess = c.startWorkerAtStore("east-activation-metrics", "east", c.store,
			"-ops-listen", addresses[0], "-management-listen", addresses[1])
		targetOps, targetManagement = "http://"+addresses[0], "http://"+addresses[1]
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
	id, err := game.AddTroop(c.ctx, "blue", "departure", foundation.Vec2{X: -2, Y: 2}, 10)
	if err != nil {
		t.Fatal(err)
	}
	const localReals = "dwe_world_real_entities"
	waitFor(t, c.ctx, "source Tick samples and projects the troop before crossing", func(ctx context.Context) error {
		count, err := nativeMotionStat(ctx, c.client, ops, `dwe_world_work_tick_sample_items_total{kind="marker_rows"}`)
		if err != nil || count < 1 {
			return fmt.Errorf("source work marker metric = %d: %v", count, err)
		}
		reals, err := nativeMotionStat(ctx, c.client, ops, localReals)
		if err != nil || reals != 1 {
			return fmt.Errorf("source projected %d Reals before departure: %v", reals, err)
		}
		return nil
	})
	var initialWatch slgWatchInventory
	if options.watch {
		waitFor(t, c.ctx, "source Watch proves the populated inventory before departure", func(ctx context.Context) error {
			got, err := readSLGWatchInventory(ctx, c.client, ops)
			if err != nil {
				return err
			}
			if got.proofs == 0 || got.seeds == 0 || got.reals != 1 {
				return fmt.Errorf("expected a complete source Watch with one Real: %+v", got)
			}
			initialWatch = got
			return nil
		})
	}
	store := geometryAuthorityStore(c)
	before := failoverRecord(t, c.ctx, store, id)
	goal := foundation.Vec2{X: 2, Y: 2}
	speed := 16.0
	if options.timerCache {
		speed = 2
	}
	if err := game.March(c.ctx, "blue", slg.MarchRequest{
		ID: "depart-cell", Troop: id, Waypoints: []foundation.Vec2{goal}, Speed: speed,
	}); err != nil {
		t.Fatal(err)
	}
	if options.anchoredPlan {
		const commits = "dwe_world_anchored_plans_total{outcome=\"committed\"}"
		count, err := nativeMotionStat(c.ctx, c.client, ops, commits)
		if err != nil || count != 1 {
			t.Fatalf("anchored plan commits = %d: %v", count, err)
		}
	}
	if options.timerCache && !options.deadlineIndex {
		waitFor(t, c.ctx, "source reuses the persisted timer before arrival", func(ctx context.Context) error {
			cached, err := nativeMotionStat(ctx, c.client, ops, "dwe_world_work_tick_sample_items_total{kind=\"timer_rows_reused\"}")
			if err != nil || cached == 0 {
				return fmt.Errorf("source reused timer work rows = %d: %v", cached, err)
			}
			t.Logf("source reused %d persisted timer work row(s)", cached)
			return nil
		})
	}
	var planned authority.Record
	if options.readOnlyActivation {
		planned = failoverRecord(t, c.ctx, store, id)
	}
	after := awaitHybridHandoff(t, c, store, before, goal)
	if options.readOnlyActivation {
		if len(planned.Timers) != 1 {
			t.Fatalf("expected original durable timer: %+v", planned.Timers)
		}
		key, err := planned.Timers[0].FiringKey()
		if err != nil {
			t.Fatal(err)
		}
		const readOnlyMetric = `dwe_http_requests_total{method="POST",route="/internal/v3/activate-timer",status="2xx"}`
		waitFor(t, c.ctx, "read-only target activation completes", func(ctx context.Context) error {
			count, err := nativeMotionStat(ctx, c.client, targetOps, readOnlyMetric)
			if err != nil || count != 1 {
				return fmt.Errorf("read-only successful peer notices = %d: %v", count, err)
			}
			return nil
		})
		current := failoverRecord(t, c.ctx, store, id)
		if current.Revision != after.Revision || current.Migration.Stage != authority.Committed ||
			current.Migration.Key == nil || *current.Migration.Key != key {
			t.Fatalf("target acknowledgement changed committed authority: %+v -> %+v", after, current)
		}
		hit, err := store.LookupReceipt(c.ctx, id, key)
		if err != nil || !hit {
			t.Fatalf("original settlement receipt = %t: %v", hit, err)
		}
		client, err := v1.NewClient(targetManagement, c.client)
		if err != nil {
			t.Fatal(err)
		}
		requireHandoffActivation(c, client, current, "timer_activation_notice")
		t.Logf("read-only native target activation preserved committed revision %d and one original timer receipt", current.Revision)
	}
	if options.deadlineIndex {
		waitFor(t, c.ctx, "V5 acknowledges one due settlement", func(ctx context.Context) error {
			deadlines, err := nativeMotionStat(ctx, c.client, ops,
				`dwe_world_work_tick_deadline_index_total{kind="deadline_rows"}`)
			if err != nil || deadlines < 1 {
				return fmt.Errorf("sparse due selections = %d: %v", deadlines, err)
			}
			settled, err := nativeMotionStat(ctx, c.client, ops, "dwe_world_event_timer_settlement_delay_seconds_count")
			if err != nil || settled != 1 {
				return fmt.Errorf("acknowledged due settlements = %d: %v", settled, err)
			}
			t.Logf("sparse scheduler selected %d due candidates and acknowledged %d settlement", deadlines, settled)
			return nil
		})
	}

	if len(after.Timers) != 0 {
		t.Fatal("committed departure retained the fired timer")
	}
	if options.watch {
		afterCommit, err := readSLGWatchInventory(c.ctx, c.client, ops)
		if err != nil {
			t.Fatal(err)
		}
		var uninterrupted bool
		waitFor(t, c.ctx, "source Watch proves a complete projection after departure", func(ctx context.Context) error {
			got, err := readSLGWatchInventory(ctx, c.client, ops)
			if err != nil {
				return err
			}
			if got.proofs <= afterCommit.proofs || got.reals != 0 || got.seeds < initialWatch.seeds ||
				got.deletes < initialWatch.deletes || got.fallbacks < initialWatch.fallbacks {
				return fmt.Errorf("post-commit inventory %+v, initial inventory %+v, commit inventory %+v", got, initialWatch, afterCommit)
			}
			if got.deletes == initialWatch.deletes && got.seeds == initialWatch.seeds {
				return fmt.Errorf("source recorded neither an incremental departure nor a complete new Watch inventory: %+v", got)
			}
			uninterrupted = got.seeds == initialWatch.seeds && got.fallbacks == initialWatch.fallbacks &&
				got.deletes > initialWatch.deletes
			t.Logf("source proved departure: %d incremental deletes, %d new snapshots, %d fallbacks, no retained Real",
				got.deletes-initialWatch.deletes, got.seeds-initialWatch.seeds, got.fallbacks-initialWatch.fallbacks)
			return nil
		})
		return uninterrupted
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
	return false
}

func TestNativeSLGWatchRecoversAfterEtcdEndpointLoss(t *testing.T) {
	cluster := startHACluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.EventWorkMarkerDelta = true
		config.EventWorkMarkerWatch = true
		config.EventTimerWorkCache = true
		config.DurableEventTimerTransfer = true
	})
	ctx, cancel := context.WithTimeout(cluster.ctx, 24*time.Second)
	defer cancel()
	store := cluster.authorityStore()
	runtime, err := profilemesh.New(cluster.config, []string{cluster.west, cluster.east}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = cluster.config.Bounds, cluster.config.ChunkSize
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	troop, err := game.AddTroop(ctx, "blue", "hazard", foundation.Vec2{X: 2, Y: 2}, 12)
	if err != nil {
		t.Fatal(err)
	}
	old := failoverRecord(t, ctx, store, troop)
	watchValue := func(ctx context.Context, kind string) (uint64, error) {
		return nativeMotionStat(ctx, cluster.client, cluster.eastOps, fmt.Sprintf("dwe_world_work_tick_marker_watch_total{kind=%q}", kind))
	}
	const sourceReals = "dwe_world_real_entities"
	var accepted, initialSeeds, initialDeletes uint64
	waitFor(t, ctx, "source Watch populated before etcd loss", func(ctx context.Context) error {
		var err error
		accepted, err = watchValue(ctx, "proved_reads")
		if err != nil || accepted < 3 {
			return fmt.Errorf("accepted Watch samples = %d: %v", accepted, err)
		}
		initialSeeds, err = watchValue(ctx, "snapshot_seeds")
		if err != nil || initialSeeds == 0 {
			return fmt.Errorf("complete Watch inventory seeds = %d: %v", initialSeeds, err)
		}
		initialDeletes, err = watchValue(ctx, "deletes")
		if err != nil {
			return err
		}
		reals, err := nativeMotionStat(ctx, cluster.client, cluster.eastOps, sourceReals)
		if err != nil || reals != 1 {
			return fmt.Errorf("source Real count = %d before etcd loss: %v", reals, err)
		}
		return nil
	})
	member := cluster.members[0]
	member.process.stop()
	cluster.spawn(cluster.west, "after-store-endpoint-loss", -8)
	waitFor(t, ctx, "source watches after the original endpoint stops", func(ctx context.Context) error {
		got, err := watchValue(ctx, "proved_reads")
		if err != nil || got < accepted+3 {
			return fmt.Errorf("Watch sample after stopping %s = %d, before = %d: %v", member.name, got, accepted, err)
		}
		return nil
	})
	goal := foundation.Vec2{X: -2, Y: 2}
	if err := game.March(ctx, "blue", slg.MarchRequest{
		ID: "watched-after-endpoint-loss", Troop: troop, Waypoints: []foundation.Vec2{goal}, Speed: 2,
	}); err != nil {
		t.Fatal(err)
	}
	var next authority.Record
	waitFor(t, ctx, "fenced timer transfer with the remaining quorum", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, troop)
		if err != nil {
			return err
		}
		if row.Authority.Node != "west" || row.Authority.Cell != "west" || row.Authority.Epoch != old.Authority.Epoch+1 ||
			row.Fencing == "" || row.Fencing == old.Fencing || row.State.Position != goal || len(row.Timers) != 0 ||
			row.Migration == nil || row.Migration.TargetFencing != row.Fencing ||
			(row.Migration.Stage != authority.Committed && row.Migration.Stage != authority.Forwarding) {
			return fmt.Errorf("awaiting migrated record: %+v", row)
		}
		next = row
		return nil
	})
	postCommitProofs, err := watchValue(ctx, "proved_reads")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "source Watch proves an empty inventory after migration", func(ctx context.Context) error {
		proved, err := watchValue(ctx, "proved_reads")
		if err != nil || proved <= postCommitProofs {
			return fmt.Errorf("post-commit Watch proofs = %d (baseline %d): %v", proved, postCommitProofs, err)
		}
		deletes, err := watchValue(ctx, "deletes")
		if err != nil {
			return err
		}
		seeds, err := watchValue(ctx, "snapshot_seeds")
		if err != nil || seeds < initialSeeds || deletes < initialDeletes {
			return fmt.Errorf("invalid Watch evidence (%d seeds, %d deletes): %v", seeds, deletes, err)
		}
		// A fresh proved inventory can start after the deletion revision. The
		// uninterrupted test independently requires an incremental deletion.
		if deletes == initialDeletes && seeds == initialSeeds {
			return fmt.Errorf("source Watch neither observed a deletion nor proved a fresh inventory")
		}
		reals, err := nativeMotionStat(ctx, cluster.client, cluster.eastOps, sourceReals)
		if err != nil || reals != 0 {
			return fmt.Errorf("source retained %d Reals after migration: %v", reals, err)
		}
		t.Logf("after stopping %s, source proved an empty inventory, incremental deletes=%d fresh snapshots=%d, committed epoch=%d",
			member.name, deletes-initialDeletes, seeds-initialSeeds, next.Authority.Epoch)
		return nil
	})
}
