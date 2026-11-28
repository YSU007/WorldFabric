package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"distributed_world_engine/internal/authority"
)

type dueReadyBatchMetrics struct {
	attempted, acknowledged [authority.MaxHandoffBatch + 1]atomic.Uint64
	results                 [dueReadyResults]atomic.Uint64
	waitCount               atomic.Uint64
	waitNanos               atomic.Int64
}

func (m *dueReadyBatchMetrics) observe(width int, result dueReadyResult, wait time.Duration) {
	m.attempted[width].Add(1)
	if result == dueReadyAcknowledged {
		m.acknowledged[width].Add(1)
	}
	m.results[result].Add(1)
	m.waitCount.Add(1)
	m.waitNanos.Add(int64(wait))
}

func (m *dueReadyBatchMetrics) writeMetrics(out io.Writer) {
	const widths = "dwe_world_due_ready_cohort_width_total"
	const results = "dwe_world_due_ready_cohort_result_total"
	const wait = "dwe_world_due_ready_formation_seconds"
	fmt.Fprintf(out, "# HELP %s Due timer Ready cohorts by width before and after a valid peer ACK.\n# TYPE %s counter\n", widths, widths)
	for width := 1; width <= authority.MaxHandoffBatch; width++ {
		fmt.Fprintf(out, "%s{stage=\"attempted\",width=\"%d\"} %d\n", widths, width, m.attempted[width].Load())
		fmt.Fprintf(out, "%s{stage=\"acknowledged\",width=\"%d\"} %d\n", widths, width, m.acknowledged[width].Load())
	}
	fmt.Fprintf(out, "# HELP %s Due timer Ready cohort transport outcomes.\n# TYPE %s counter\n", results, results)
	for result, name := range [...]string{
		dueReadySingleton: "singleton", dueReadyAcknowledged: "acknowledged",
		dueReadyUnsupported: "unsupported", dueReadyReconcile: "reconcile", dueReadyCanceled: "canceled",
	} {
		fmt.Fprintf(out, "%s{outcome=\"%s\"} %d\n", results, name, m.results[result].Load())
	}
	fmt.Fprintf(out, "# HELP %s Time between the first eligible Ready job and sealing the cohort.\n# TYPE %s summary\n", wait, wait)
	fmt.Fprintf(out, "%s_sum %g\n%s_count %d\n", wait, time.Duration(m.waitNanos.Load()).Seconds(), wait, m.waitCount.Load())
}
