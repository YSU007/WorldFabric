package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"distributed_world_engine/internal/authority"
)

type deadlineIndexMetrics struct {
	attempt, success                     atomic.Uint64
	deadlineRows, recoveryRows           atomic.Uint64
	canonicalRows                        atomic.Uint64
	projectionAttempt, projectionSuccess atomic.Uint64
	oldestDue                            atomic.Int64
	settlementDelay                      durationHistogram
}

func (m *deadlineIndexMetrics) observe(result authority.EventCandidates, cutoff time.Time) {
	m.success.Add(1)
	m.deadlineRows.Add(uint64(result.DeadlineRows))
	m.recoveryRows.Add(uint64(result.RecoveryRows))
	m.canonicalRows.Add(uint64(len(result.Records)))
	var lag time.Duration
	if !result.OldestDue.IsZero() {
		lag = max(0, cutoff.Sub(result.OldestDue))
	}
	m.oldestDue.Store(int64(lag))
}

func (m *deadlineIndexMetrics) writeMetrics(out io.Writer) {
	const (
		count      = "dwe_world_work_tick_deadline_index_total"
		oldest     = "dwe_world_work_tick_oldest_due_seconds"
		settlement = "dwe_world_event_timer_settlement_delay_seconds"
	)
	io.WriteString(out, "# HELP "+count+" Sparse deadline reads and independent complete inventory refreshes.\n# TYPE "+count+" counter\n")
	for _, item := range []struct {
		kind    string
		counter *atomic.Uint64
	}{
		{"attempt", &m.attempt},
		{"success", &m.success},
		{"deadline_rows", &m.deadlineRows},
		{"recovery_rows", &m.recoveryRows},
		{"canonical_rows", &m.canonicalRows},
		{"projection_attempt", &m.projectionAttempt},
		{"projection_success", &m.projectionSuccess},
	} {
		fmt.Fprintf(out, "%s{kind=%q} %d\n", count, item.kind, item.counter.Load())
	}
	fmt.Fprintf(out, "# HELP %[1]s Lateness of the oldest deadline in the latest successful bounded deadline page.\n# TYPE %[1]s gauge\n%[1]s %[2]g\n",
		oldest, time.Duration(m.oldestDue.Load()).Seconds())
	io.WriteString(out, "# HELP "+settlement+" Deadline to acknowledgement of a timer result during due execution.\n# TYPE "+settlement+" histogram\n")
	writeDurationHistogram(out, settlement, "", "", &m.settlementDelay)
}
