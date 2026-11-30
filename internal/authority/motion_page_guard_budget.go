package authority

import (
	"encoding/json"
	"time"

	"distributed_world_engine/engine/foundation"
)

type pageGuardBudget struct {
	checks int
	writes int
	bytes  int
}

// FittingV2PageGuardedBatch returns a page-aligned prefix of sorted candidates.
// It includes a whole first page even if its inputs exceed the budget, so the
// ordinary known-no-write fallback can release those inputs and move the page.
func (w *MotionWriter) FittingV2PageGuardedBatch(records []Record, inputs []MotionVelocityInput, now time.Time, step time.Duration) int {
	backend := w.store.motionPages
	if backend == nil || !backend.wireV2 || len(records) == 0 {
		return len(records)
	}
	var byID map[foundation.EntityID]MotionVelocityInput
	if len(inputs) != 0 {
		byID = make(map[foundation.EntityID]MotionVelocityInput, len(inputs))
		for _, input := range inputs {
			byID[input.Command.Target] = input
		}
	}
	budget := pageGuardBudget{
		checks: motionFenceChecks + 1,
		bytes:  len(w.memberCheck.Key) + len(w.topologyCheck.Key) + len(w.store.placementWriteFence.Key),
	}
	for start := 0; start < len(records); {
		id := records[start].Authority.Entity
		group := backend.pageGroup(id)
		end := start + 1
		for end < len(records) && backend.pageGroup(records[end].Authority.Entity) == group {
			end++
		}
		pageKey := backend.pageKey(w.member.Node, id)
		guardKey := backend.baseGuardKey(w.member.Node, id)
		budget.checks += 2
		budget.bytes += len(pageKey) + len(guardKey)
		usedInputs := 0
		for _, record := range records[start:end] {
			input, found := byID[record.Authority.Entity]
			if !found {
				continue
			}
			usedInputs++
			budget.checks++
			budget.writes += 2
			base := record.tickBase
			if base == nil {
				continue
			}
			// A plan that cannot be encoded will use the existing fallback.
			next, receipt, valid := w.planGuardedVelocityAndStep(base.record, input, now, step)
			if valid {
				body, err := json.Marshal(next)
				if err == nil {
					budget.bytes += 2*len(receipt.Key) + len(receipt.Data) + len(base.physicalBase.Key) + len(body)
				}
			}
		}
		if usedInputs < end-start {
			budget.writes++
			// A page can contain older overlays outside the moving roster.
			budget.bytes += len(pageKey) + motionPageHeaderBytes + backend.pageWidth*motionPageV2MaxEntryBytes
		}
		if usedInputs != 0 {
			budget.writes++
			budget.bytes += len(guardKey) + 1
		}
		if budget.checks > maxMotionOperationsPerList || budget.writes > maxMotionOperationsPerList || budget.bytes > maxMotionBytes {
			if start == 0 {
				return end
			}
			return start
		}
		start = end
	}
	return len(records)
}
