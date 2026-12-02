package authority

import (
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type pageGuardBudget struct {
	inputs int
	checks int
	writes int
	bytes  int
}

// EnableSampledPageGuardBudget opts a wide-page writer into a larger candidate
// set and a tighter estimate for fully sampled motion pages. Call before use.
func (w *MotionWriter) EnableSampledPageGuardBudget() {
	backend := w.store.motionPages
	w.sampledPageBudget = backend != nil && backend.wireV2 && backend.pageWidth == WideMotionPageWidth
}

// FittingV2PageGuardedBatch returns a page-aligned prefix of sorted candidates.
// It includes a whole first page even if its inputs exceed the budget, so the
// ordinary known-no-write fallback can release those inputs and move the page.
func (w *MotionWriter) FittingV2PageGuardedBatch(records []Record, inputs []MotionVelocityInput, now time.Time, step time.Duration) int {
	backend := w.store.motionPages
	if backend == nil || !backend.wireV2 || len(records) == 0 {
		return len(records)
	}
	if w.sampledPageBudget {
		w.compactMu.Lock()
		defer w.compactMu.Unlock()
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
		moving := 0
		changedBase := false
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
				moving++
				continue
			}
			changedBase = true
			budget.inputs++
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
		if moving != 0 {
			budget.writes++
			rows := backend.pageWidth
			if w.sampledPageBudget {
				rows = min(rows, w.sampledPageGuardRows(records[start:end], pageKey, guardKey)+moving)
			}
			budget.bytes += len(pageKey) + motionPageHeaderBytes + rows*motionPageV2MaxEntryBytes
		}
		if changedBase {
			budget.writes++
			budget.bytes += len(guardKey) + 1
		}
		if budget.inputs > backend.guardedVelocityLimit() || budget.checks > maxMotionOperationsPerList ||
			budget.writes > maxMotionOperationsPerList || budget.bytes > maxMotionBytes {
			if start == 0 {
				return end
			}
			return start
		}
		start = end
	}
	return len(records)
}

// sampledPageGuardRows returns a bound on the existing overlays. A planned
// move adds at most one row, and the V3 codec only replaces V2 when smaller.
// A known newer tail, a missing proof or a mixed cohort needs the full width.
// The caller holds compactMu while reading the writer's acknowledged tail.
func (w *MotionWriter) sampledPageGuardRows(records []Record, pageKey, guardKey string) int {
	width := w.store.motionPages.pageWidth
	first := records[0].tickBase
	if first == nil {
		return width
	}
	page := first.compactPage
	count := len(page.page.rows)
	if page.check.Key != pageKey || page.baseGuard.Key != guardKey ||
		page.check.Revision < 0 || (page.check.Revision == 0) != (count == 0) || count > width {
		return width
	}
	if tail := w.compactTail; tail.check.Key == pageKey &&
		(tail.check.Revision > page.check.Revision || tail.baseGuard.Revision > page.baseGuard.Revision) {
		return width
	}
	for _, record := range records {
		sample := record.tickBase
		if sample == nil || sample.store != w.store || sample.physicalBase.Revision <= 0 ||
			sample.physicalBase.Revision > page.baseGuard.Revision || sample.compactPage.check != page.check ||
			sample.compactPage.baseGuard != page.baseGuard || len(sample.compactPage.page.rows) != count {
			return width
		}
	}
	return count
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
