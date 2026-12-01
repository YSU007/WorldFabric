package authority

import (
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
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
	stampedRoster := false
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
		hasMove, changedBase := false, false
		for _, record := range records[start:end] {
			if write, marker := w.estimateGuardedStop(record, now, step); write.Key != "" {
				changedBase = true
				budget.writes++
				budget.bytes += len(write.Key) + len(write.Data)
				if marker.Key != "" {
					budget.writes++
					budget.bytes += len(marker.Key) + len(marker.Data)
					if w.store.stickyMotionRosterStamp && !stampedRoster {
						stampedRoster = true
						budget.writes++
						budget.bytes += len(w.store.workRosterStampKey(w.member.Node)) + len(workRosterStampV1)
					}
				}
				continue
			}
			input, found := byID[record.Authority.Entity]
			if !found {
				hasMove = true
				continue
			}
			changedBase = true
			budget.checks++
			budget.writes += 2
			base := record.tickBase
			if base == nil {
				continue
			}
			// A plan that cannot be encoded will use the existing fallback.
			_, receipt, body, valid := w.guardedVelocityWrites(base, input, now, step)
			if valid {
				budget.bytes += 2*len(receipt.Key) + len(receipt.Data) + len(base.physicalBase.Key) + len(body)
			}
		}
		if hasMove {
			budget.writes++
			// A page can contain older overlays outside the moving roster.
			budget.bytes += len(pageKey) + motionPageHeaderBytes + backend.pageWidth*motionPageV2MaxEntryBytes
			if backend.relativeBounds != nil {
				// A mixed page can retain a relative row even when its bitmap
				// and column metadata exceed that row's coordinate savings.
				budget.bytes += motionV3MetadataBytes + replayMotionBitmapBytes(backend.pageWidth)
			}
		}
		if changedBase {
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

func (w *MotionWriter) estimateGuardedStop(record Record, now time.Time, step time.Duration) (base, marker authoritykv.Write) {
	sample := record.tickBase
	if !w.guardedStops || sample == nil {
		return base, marker
	}
	command, accepted := w.plan(sample.record, now, step)
	if !accepted || command.Kind != entity.SetVelocity {
		return base, marker
	}
	stopped, _, err := w.prepareMotionRecord(record, now, step)
	if err != nil {
		return base, marker
	}
	base, marker, _ = w.guardedStopWrites(stopped, sample.physicalBase.Key)
	return base, marker
}
