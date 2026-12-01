package meshnode

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestWorkTickMetricsCountCanonicalSettledStationaryRows(t *testing.T) {
	var counters workTickSampleMetrics
	for _, rows := range []int{2, 0, 3} {
		counters.observe(authority.WorkTickSampleStats{CanonicalSettledStationaryRows: rows}, false, false)
	}
	var output strings.Builder
	counters.writeMetrics(&output)
	want := "dwe_world_work_tick_sample_items_total{kind=\"canonical_settled_stationary_rows\"} 5\n"
	if !strings.Contains(output.String(), want) {
		t.Fatalf("missing settled canonical counter %q", want)
	}
}

func TestWorkTickMetricsSeparateSettledAndTimerRows(t *testing.T) {
	var counters workTickSampleMetrics
	var output strings.Builder
	counters.writeMetrics(&output)
	if strings.Contains(output.String(), "settled_rows_cached") || strings.Contains(output.String(), "settled_rows_reused") {
		t.Fatal("inactive settled counters appeared")
	}
	counters.observe(authority.WorkTickSampleStats{
		TimerRowsCached: 3, TimerRowsReused: 1, SettledRowsCached: 7, SettledRowsReused: 5,
	}, false, false)
	output.Reset()
	counters.writeMetrics(&output)
	for _, label := range []string{
		`{kind="timer_rows_cached"} 3`, `{kind="timer_rows_reused"} 1`,
		`{kind="settled_rows_cached"} 7`, `{kind="settled_rows_reused"} 5`,
	} {
		if !strings.Contains(output.String(), "dwe_world_work_tick_sample_items_total"+label+"\n") {
			t.Fatalf("missing counter %s", label)
		}
	}
}

func TestWorkTickMetricsExposeMarkerPrefetchEvidence(t *testing.T) {
	var counters workTickSampleMetrics
	var output strings.Builder
	counters.writeMetrics(&output)
	if strings.Contains(output.String(), "dwe_world_work_tick_marker_prefetch_total") {
		t.Fatal("inactive prefetch series appeared")
	}
	counters.observe(authority.WorkTickSampleStats{
		MarkerPrefetchAttempts: 1, MarkerPrefetchRequested: 64, MarkerPrefetchReused: 63,
	}, false, false)
	counters.observe(authority.WorkTickSampleStats{
		MarkerPrefetchAttempts: 1, MarkerPrefetchRequested: 64,
	}, false, false)
	output.Reset()
	counters.writeMetrics(&output)
	for _, label := range []string{
		`{kind="attempted_reads"} 2`, `{kind="requested_rows"} 128`, `{kind="reused_rows"} 63`,
	} {
		if !strings.Contains(output.String(), "dwe_world_work_tick_marker_prefetch_total"+label+"\n") {
			t.Fatalf("missing prefetch counter %s", label)
		}
	}
}

func TestWorkTickMetricsExposeColdRosterShardEvidence(t *testing.T) {
	var counters workTickSampleMetrics
	for i := 1; i <= 2; i++ {
		counters.observe(authority.WorkTickSampleStats{
			MarkerRosterColdSharded: true, MarkerRosterColdShardsShared: i, MarkerRosterColdShardRowsCopied: i + 1,
			MarkerRosterColdCachedRows: 11_875, MarkerRosterColdCachedBytes: i * 1000,
		}, false, false)
	}
	counters.observe(authority.WorkTickSampleStats{}, false, false)
	var output strings.Builder
	counters.writeRosterColdShardsMetrics(&output)
	for _, line := range []string{
		`dwe_world_work_roster_cold_shards_enabled 1`,
		`dwe_world_work_tick_roster_cold_shards_total{kind="shards_shared"} 3`,
		`dwe_world_work_tick_roster_cold_shards_total{kind="rows_copied"} 5`,
		`dwe_world_work_roster_cold_cache_rows 11875`, `dwe_world_work_roster_cold_cache_encoded_bytes 2000`,
	} {
		if !strings.Contains(output.String(), line+"\n") {
			t.Fatalf("missing cold roster cache evidence %q", line)
		}
	}
}

func TestDurableTickStageMetrics(t *testing.T) {
	const (
		duration = "dwe_world_durable_tick_stage_duration_seconds"
		failures = "dwe_world_durable_tick_stage_failures_total"
	)
	var counters loadCounters
	batch := &counters.tickStages[tickStageMotionBatch]
	batch.observe(4*time.Millisecond, nil)
	batch.observe(10*time.Millisecond, errors.Join(
		authority.ErrConflict,
		fmt.Errorf("private-state: %w", authority.ErrConflict),
		errors.Join(authoritykv.ErrResultUnknown, context.DeadlineExceeded),
	))
	batch.observe(6*time.Second, errors.New("private-failure"))
	counters.observeTickStage(tickStageEntityJobs, time.Now(), ErrPeerUnavailable)

	var output strings.Builder
	counters.writeTickStageMetrics(&output)
	for _, want := range []string{
		duration + `_bucket{stage="motion_batch",le="0.005"} 1`,
		duration + `_bucket{stage="motion_batch",le="0.01"} 2`,
		duration + `_bucket{stage="motion_batch",le="5"} 2`,
		duration + `_bucket{stage="motion_batch",le="+Inf"} 3`,
		duration + `_count{stage="motion_batch"} 3`,
		duration + `_sum{stage="motion_batch"} 6.014`,
		duration + `_count{stage="entity_jobs"} 1`,
		duration + `_count{stage="publish"} 0`,
		failures + `{stage="motion_batch",cause="conflict"} 1`,
		failures + `{stage="motion_batch",cause="result_unknown"} 1`,
		failures + `{stage="motion_batch",cause="deadline"} 1`,
		failures + `{stage="motion_batch",cause="other"} 1`,
		failures + `{stage="entity_jobs",cause="peer_unavailable"} 1`,
		failures + `{stage="publish",cause="conflict"} 0`,
	} {
		if !strings.Contains(output.String(), want+"\n") {
			t.Errorf("missing metric %q", want)
		}
	}
	if strings.Contains(output.String(), "private-") {
		t.Fatal("metrics exposed underlying error text")
	}
}

func TestMotionLockWaitRecordsBlockedTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	node := newTickFixture(t, authoritykv.NewMemory())
	node.motionMu.RLock()
	held := true
	defer func() {
		if held {
			node.motionMu.RUnlock()
		}
	}()
	done := make(chan error, 1)
	go func() { done <- node.tick(ctx) }()
	// A pending writer prevents new readers even while our reader holds
	// the lock. Observe that point before timing the injected block.
	for node.motionMu.TryRLock() {
		node.motionMu.RUnlock()
		if ctx.Err() != nil {
			t.Fatal("Tick did not begin waiting for the motion lock")
		}
		runtime.Gosched()
	}
	blockStarted := time.Now()
	time.Sleep(2 * time.Millisecond)
	blockedFor := time.Since(blockStarted)
	if node.load.motionLockWait[motionLockTick].nanos.Load() != 0 {
		t.Fatal("wait was recorded before the Tick acquired its lock")
	}
	node.motionMu.RUnlock()
	held = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	wait := time.Duration(node.load.motionLockWait[motionLockTick].nanos.Load())
	sample := time.Duration(node.load.tickStages[tickStageSample].nanos.Load())
	if wait < blockedFor || sample < wait {
		t.Fatalf("injected block %s, Tick lock wait %s, compatible sample total %s", blockedFor, wait, sample)
	}
	assertMotionLockWaitCounts(t, &node.load, 1, 0)
}

func TestMotionLockWaitRecordsProtectedCommandOnlyAfterStripe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	node := newTickFixture(t, authoritykv.NewMemory())
	// A slow job can take a stripe without entering the motion barrier.
	node.lockAuthorityWrite(2, false)()
	node.motionMu.Lock()
	held := true
	defer func() {
		if held {
			node.motionMu.Unlock()
		}
	}()
	done := make(chan struct{})
	go func() {
		unlock := node.lockAuthorityWrite(1, true)
		unlock()
		close(done)
	}()
	for node.authorityWrites[1].TryLock() {
		node.authorityWrites[1].Unlock()
		if ctx.Err() != nil {
			t.Fatal("protected command did not acquire its entity stripe")
		}
		runtime.Gosched()
	}
	if node.load.motionLockWait[motionLockCommand].nanos.Load() != 0 {
		t.Fatal("command acquisition was recorded while the stripe holder was still blocked")
	}
	node.motionMu.Unlock()
	held = false
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if node.load.motionLockWait[motionLockCommand].nanos.Load() == 0 {
		t.Fatal("protected command wait was not recorded")
	}
	assertMotionLockWaitCounts(t, &node.load, 0, 1)
}

func assertMotionLockWaitCounts(t *testing.T, counters *loadCounters, tick, command int) {
	t.Helper()
	var out strings.Builder
	counters.writeMotionLockWaitMetrics(&out)
	for path, expected := range map[string]int{"tick": tick, "command": command} {
		line := fmt.Sprintf("dwe_world_motion_lock_wait_seconds_count{path=%q} %d\n", path, expected)
		if !strings.Contains(out.String(), line) {
			t.Errorf("missing metric %q", line)
		}
	}
}
