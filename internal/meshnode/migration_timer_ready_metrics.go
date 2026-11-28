package meshnode

import (
	"fmt"
	"io"
	"sync"
	"time"

	"distributed_world_engine/internal/authority"
)

type dueReadyBatchMetrics struct {
	mu     sync.Mutex
	totals dueReadyBatchTotals
}

type dueReadyBatchTotals struct {
	attempted, acknowledged [authority.MaxHandoffBatch + 1]uint64
	results                 [dueReadyResults]uint64
	waitCount               uint64
	waitNanos               int64
}

func (m *dueReadyBatchMetrics) observe(width int, result dueReadyResult, wait time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.totals.attempted[width]++
	if result == dueReadyAcknowledged {
		m.totals.acknowledged[width]++
	}
	m.totals.results[result]++
	m.totals.waitCount++
	m.totals.waitNanos += int64(wait)
}

func (m *dueReadyBatchMetrics) snapshot() dueReadyBatchTotals {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.totals
}

func (m *dueReadyBatchMetrics) writeMetrics(out io.Writer) {
	const widths = "dwe_world_due_ready_cohort_width_total"
	const results = "dwe_world_due_ready_cohort_result_total"
	const wait = "dwe_world_due_ready_formation_seconds"
	totals := m.snapshot()
	fmt.Fprintf(out, "# HELP %s Due timer Ready cohorts by width before and after a valid peer ACK.\n# TYPE %s counter\n", widths, widths)
	for width := 1; width <= authority.MaxHandoffBatch; width++ {
		fmt.Fprintf(out, "%s{stage=\"attempted\",width=\"%d\"} %d\n", widths, width, totals.attempted[width])
		fmt.Fprintf(out, "%s{stage=\"acknowledged\",width=\"%d\"} %d\n", widths, width, totals.acknowledged[width])
	}
	fmt.Fprintf(out, "# HELP %s Due timer Ready cohort transport outcomes.\n# TYPE %s counter\n", results, results)
	for result, name := range [...]string{
		dueReadySingleton: "singleton", dueReadyAcknowledged: "acknowledged",
		dueReadyUnsupported: "unsupported", dueReadyReconcile: "reconcile", dueReadyCanceled: "canceled",
	} {
		fmt.Fprintf(out, "%s{outcome=\"%s\"} %d\n", results, name, totals.results[result])
	}
	fmt.Fprintf(out, "# HELP %s Time between the first eligible Ready job and sealing the cohort.\n# TYPE %s summary\n", wait, wait)
	fmt.Fprintf(out, "%s_sum %g\n%s_count %d\n", wait, time.Duration(totals.waitNanos).Seconds(), wait, totals.waitCount)
}
