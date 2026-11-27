package meshnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

type tickStage uint8

const (
	tickStageSample tickStage = iota
	tickStageMotionBatch
	tickStageEntityJobs
	tickStagePublish
	tickStageCount
)

var tickStageNames = [tickStageCount]string{
	tickStageSample:      "sample",
	tickStageMotionBatch: "motion_batch",
	tickStageEntityJobs:  "entity_jobs",
	tickStagePublish:     "publish",
}

var tickDurationBounds = [...]time.Duration{
	time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond,
	50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	time.Second, 5 * time.Second,
}

var tickFailureCauses = [...]struct {
	name string
	err  error
}{
	{"conflict", authority.ErrConflict},
	{"fenced", authority.ErrFenced},
	{"frozen", authority.ErrFrozen},
	{"member_unavailable", authority.ErrNoMember},
	{"result_unknown", authoritykv.ErrResultUnknown},
	{"store_unavailable", authoritykv.ErrUnavailable},
	{"store_rejected", authoritykv.ErrRejected},
	{"peer_unavailable", ErrPeerUnavailable},
	{"motion_limit", authority.ErrMotionLimit},
	{"motion_record", authority.ErrMotionRecord},
	{"version_exhausted", entity.ErrExhausted},
	{"deadline", context.DeadlineExceeded},
	{"canceled", context.Canceled},
	{"other", nil},
}

type durationHistogram struct {
	// Store disjoint buckets and calculate cumulative counts on scrape. The
	// last bucket includes observations above every finite bound.
	buckets [len(tickDurationBounds) + 1]atomic.Uint64
	nanos   atomic.Uint64
}

type tickStageMetrics struct {
	durationHistogram
	failures [len(tickFailureCauses)]atomic.Uint64
}

type motionLockPath uint8

const (
	motionLockTick motionLockPath = iota
	motionLockCommand
	motionLockPathCount
)

func (c *loadCounters) observeTickStage(stage tickStage, started time.Time, err error) {
	c.tickStages[stage].observe(time.Since(started), err)
}

func (m *durationHistogram) observe(duration time.Duration) {
	bucket := sort.Search(len(tickDurationBounds), func(i int) bool {
		return duration <= tickDurationBounds[i]
	})
	m.nanos.Add(uint64(duration))
	m.buckets[bucket].Add(1)
}

func (m *tickStageMetrics) observe(duration time.Duration, err error) {
	m.durationHistogram.observe(duration)
	if err == nil {
		return
	}
	classified := false
	for i, cause := range tickFailureCauses[:len(tickFailureCauses)-1] {
		if errors.Is(err, cause.err) {
			m.failures[i].Add(1)
			classified = true
		}
	}
	if !classified {
		m.failures[len(tickFailureCauses)-1].Add(1)
	}
}

func (c *loadCounters) writeTickStageMetrics(out io.Writer) {
	const (
		durationMetric = "dwe_world_durable_tick_stage_duration_seconds"
		failureMetric  = "dwe_world_durable_tick_stage_failures_total"
	)
	writeStageMetrics(out, durationMetric, failureMetric, "durable tick", tickStageNames[:], c.tickStages[:])
}

type motionBatchCounters struct {
	acknowledged atomic.Uint64
	rows         atomic.Uint64
	splits       atomic.Uint64
	unknown      atomic.Uint64

	rowCASBatches, rowCASFallbacks atomic.Uint64
	rowCASApplied, rowCASSkipped   atomic.Uint64
	rowCASFence, rowCASUnknown     atomic.Uint64
}

func (m *motionBatchCounters) observeRowCAS(result authority.IndependentMotionResult, err error) {
	if !result.UsedRowCAS {
		m.rowCASFallbacks.Add(1)
		return
	}
	m.rowCASBatches.Add(1)
	if err != nil {
		if errors.Is(err, authority.ErrMotionFence) {
			m.rowCASFence.Add(1)
		}
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			m.rowCASUnknown.Add(1)
		}
		return
	}
	var applied uint64
	for _, ok := range result.Applied {
		if ok {
			applied++
		}
	}
	m.rowCASApplied.Add(applied)
	m.rowCASSkipped.Add(uint64(len(result.Applied)) - applied)
}

func (m *motionBatchCounters) writeMetrics(out io.Writer) {
	write := func(name, description string, value uint64) {
		fmt.Fprintf(out, "# HELP %[1]s %[2]s\n# TYPE %[1]s counter\n%[1]s %[3]d\n", name, description, value)
	}
	write("dwe_world_motion_batch_acknowledged_total", "Same-cell motion batch calls returning successful results.", m.acknowledged.Load())
	write("dwe_world_motion_batch_rows_acknowledged_total", "Entity motion steps with acknowledged results from same-cell batches.", m.rows.Load())
	write("dwe_world_motion_batch_splits_total", "Definitively unapplied motion batch calls split into smaller groups.", m.splits.Load())
	write("dwe_world_motion_batch_unknown_total", "Motion batch calls reporting an unknown commit outcome.", m.unknown.Load())

	const row = "dwe_world_motion_row_cas_total"
	io.WriteString(out, "# HELP "+row+" Independent motion batch outcomes and acknowledged motion rows.\n# TYPE "+row+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"batches\"} %d\n", row, m.rowCASBatches.Load())
	fmt.Fprintf(out, "%s{kind=\"fallback_batches\"} %d\n", row, m.rowCASFallbacks.Load())
	fmt.Fprintf(out, "%s{kind=\"applied_rows\"} %d\n", row, m.rowCASApplied.Load())
	fmt.Fprintf(out, "%s{kind=\"skipped_rows\"} %d\n", row, m.rowCASSkipped.Load())
	fmt.Fprintf(out, "%s{kind=\"fence_failures\"} %d\n", row, m.rowCASFence.Load())
	fmt.Fprintf(out, "%s{kind=\"unknown_batches\"} %d\n", row, m.rowCASUnknown.Load())
}

func (c *loadCounters) writeMotionLockWaitMetrics(out io.Writer) {
	const metric = "dwe_world_motion_lock_wait_seconds"
	io.WriteString(out, "# HELP "+metric+" Wait to acquire the durable motion lock. Command wait starts after the entity stripe is acquired.\n# TYPE "+metric+" histogram\n")
	writeDurationHistogram(out, metric, "path", "tick", &c.motionLockWait[motionLockTick])
	writeDurationHistogram(out, metric, "path", "command", &c.motionLockWait[motionLockCommand])
}

func writeStageMetrics(out io.Writer, durationMetric, failureMetric, description string, stages []string, observations []tickStageMetrics) {
	io.WriteString(out, "# HELP "+durationMetric+" Wall time of "+description+" stage attempts.\n# TYPE "+durationMetric+" histogram\n")
	for i, stage := range stages {
		writeDurationHistogram(out, durationMetric, "stage", stage, &observations[i].durationHistogram)
	}
	io.WriteString(out, "# HELP "+failureMetric+" Stage attempts reporting a cause.\n# TYPE "+failureMetric+" counter\n")
	for i, stage := range stages {
		for k, cause := range tickFailureCauses {
			fmt.Fprintf(out, "%s{stage=%q,cause=%q} %d\n", failureMetric, stage, cause.name, observations[i].failures[k].Load())
		}
	}
}

func writeDurationHistogram(out io.Writer, metric, label, value string, m *durationHistogram) {
	var count uint64
	for i, upper := range tickDurationBounds {
		count += m.buckets[i].Load()
		fmt.Fprintf(out, "%s_bucket{%s=%q,le=\"%g\"} %d\n", metric, label, value, upper.Seconds(), count)
	}
	count += m.buckets[len(tickDurationBounds)].Load()
	fmt.Fprintf(out, "%s_bucket{%s=%q,le=\"+Inf\"} %d\n", metric, label, value, count)
	fmt.Fprintf(out, "%s_count{%s=%q} %d\n", metric, label, value, count)
	fmt.Fprintf(out, "%s_sum{%s=%q} %g\n", metric, label, value, float64(m.nanos.Load())/float64(time.Second))
}
