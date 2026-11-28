package meshnode

import (
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
)

// dueTimerDestination only nominates the first currently due timer. A later
// cross-cell command cannot bypass an earlier local timer on this entity.
func (n *Node) dueTimerDestination(row authority.Record, top *meshTopology, cutoff time.Time) (foundation.CellID, int) {
	if top == nil || row.Deleted || !n.owns(row) || (row.Migration != nil && unfinished(row.Migration.Stage)) {
		return "", -1
	}
	due := row.DueTimerIndex(cutoff)
	if due < 0 || !row.Timers[due].Command.Moves() {
		return "", -1
	}
	cell, found := top.partition.Locate(row.Timers[due].Command.Vector)
	if !found || cell == row.Authority.Cell {
		return "", -1
	}
	return cell, due
}

// groupDueTimerHandoffs forms cohorts from one sampled batch of work, before
// starting any peer request. Revalidation against current fences belongs to
// the canonical preparation transaction.
func (n *Node) groupDueTimerHandoffs(records []authority.Record, jobs []int, cutoff time.Time) []tickHandoffTask {
	top := n.topology.Load()
	tasks := make([]tickHandoffTask, 0, len(jobs))
	batchByTarget := make(map[foundation.CellID]int)
	for _, i := range jobs {
		cell, _ := n.dueTimerDestination(records[i], top, cutoff)
		if cell != "" {
			if batch, found := batchByTarget[cell]; found && len(tasks[batch].indices) < authority.MaxDueTimerHandoffBatch {
				tasks[batch].indices = append(tasks[batch].indices, i)
				continue
			}
			batchByTarget[cell] = len(tasks)
		}
		tasks = append(tasks, tickHandoffTask{cell: cell, indices: []int{i}})
	}
	for i := range tasks {
		if len(tasks[i].indices) == 1 {
			tasks[i].cell = ""
		}
	}
	return tasks
}
