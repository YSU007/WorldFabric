package meshnode

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/internal/authority"
)

func (n *Node) durableMotionParallelism() int {
	return max(1, n.config.DurableMotionParallelism)
}

type tickMotionGroup struct {
	indices  []int
	jobIndex int
	jobs     []int
	readback bool
	err      error
}

func captureMotionGroup(indices []int, jobIndex int) tickMotionGroup {
	return tickMotionGroup{indices: slices.Clone(indices), jobIndex: jobIndex}
}

// runMotionGroups runs one bounded wave inside motionMu. Groups read and
// replace disjoint record entries, and each owns its scalar fallback list.
func (n *Node) runMotionGroups(ctx context.Context, writer *authority.MotionWriter, records []authority.Record,
	groups []tickMotionGroup, jobs []int, now time.Time,
) ([]int, bool, error) {
	if err := ctx.Err(); err != nil {
		return jobs, false, err
	}
	if len(groups) > 1 {
		n.load.motionBatches.parallelWaves.Add(1)
	}
	run := func(group *tickMotionGroup) {
		var pending [authority.MaxMotionBatch]authority.Record
		for i, index := range group.indices {
			pending[i] = records[index]
		}
		group.readback, group.err = n.flushMotion(ctx, writer, records, pending[:len(group.indices)], group.indices, now, &group.jobs)
	}
	var wait sync.WaitGroup
	for i := 1; i < len(groups); i++ {
		wait.Add(1)
		go func(group *tickMotionGroup) {
			defer wait.Done()
			run(group)
		}(&groups[i])
	}
	run(&groups[0])
	wait.Wait()

	added := 0
	var readback bool
	var failures error
	for _, group := range groups {
		// Slow jobs that occurred before the original flush remain
		// before its split fallbacks, regardless of completion order.
		jobs = slices.Insert(jobs, group.jobIndex+added, group.jobs...)
		added += len(group.jobs)
		readback = readback || group.readback
		if group.err != nil {
			failures = errors.Join(failures, group.err)
		}
	}
	return jobs, readback, failures
}
