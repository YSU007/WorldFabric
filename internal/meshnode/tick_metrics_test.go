package meshnode

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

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
