package workload

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type mmoOperation struct {
	elapsed    time.Duration
	err        error
	visible    int
	attempted  bool
	errorClass operationErrorClass
}

func (s *mmoScenario) runOperations(ctx context.Context, path string, count int, operate func(int) mmoOperation,
	beforeRecord func([]mmoOperation),
) {
	record := func(outcome mmoOperation) {
		s.work.recordMMO(path, outcome)
		s.report.VisibleItems += uint64(outcome.visible)
	}
	workers := min(s.config.Parallelism, count)
	if workers <= 1 && beforeRecord == nil {
		for i := 0; i < count && ctx.Err() == nil; i++ {
			record(operate(i))
		}
		return
	}
	if cap(s.results) < count {
		s.results = make([]mmoOperation, count)
	}
	results := s.results[:count]
	clear(results)
	runParallelOperations(ctx, count, workers, func(i int) {
		outcome := operate(i)
		outcome.attempted = true
		results[i] = outcome
	})
	if beforeRecord != nil {
		beforeRecord(results)
	}
	// Preserve deterministic error and result aggregation order.
	for _, outcome := range results {
		if outcome.attempted {
			record(outcome)
		}
	}
}

// runParallelOperations joins the complete phase before the caller can tick
// or give any player a new intent. Workers pull from a bounded index range.
func runParallelOperations(ctx context.Context, count, workers int, operate func(int)) {
	var next atomic.Int64
	var done sync.WaitGroup
	work := func() {
		for ctx.Err() == nil {
			i := int(next.Add(1) - 1)
			if i >= count {
				return
			}
			operate(i)
		}
	}
	for range workers - 1 {
		done.Add(1)
		go func() {
			defer done.Done()
			work()
		}()
	}
	work()
	done.Wait()
}

// Call before phaseLatency sorts the recorded samples.
func (s *mmoScenario) firstRoundLatency() map[string]int64 {
	latencies := make(map[string]int64, 2)
	if len(s.inputPhase) != 0 {
		latencies["input"] = s.inputPhase[0]
	}
	if len(s.observePhase) != 0 {
		latencies["observe"] = s.observePhase[0]
	}
	return latencies
}

func (s *mmoScenario) phaseLatency() map[string]Percentiles {
	if len(s.inputPhase)+len(s.observePhase) == 0 {
		return nil
	}
	result := make(map[string]Percentiles, 2)
	if len(s.inputPhase) != 0 {
		slices.Sort(s.inputPhase)
		result["input"] = percentiles(s.inputPhase)
	}
	if len(s.observePhase) != 0 {
		slices.Sort(s.observePhase)
		result["observe"] = percentiles(s.observePhase)
	}
	return result
}
