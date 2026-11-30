package authority

import (
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// MaxPageGuardMotionBatch bounds the worker's opt-in candidate set. The raw
// transaction still has the existing comparison, write and byte budgets.
const MaxPageGuardMotionBatch = 192

// TryCommitPageGuarded attempts one pure position batch from complete
// compact snapshots. A nil error with committed=false permits ordinary
// per-record CAS. All errors are terminal for the caller's presented batch.
func (w *MotionWriter) TryCommitPageGuarded(ctx context.Context, records []Record, now time.Time, step time.Duration,
	remember func(foundation.EntityID, MotionVelocityProof),
) (updated []Record, committed bool, err error) {
	backend := w.store.motionPages
	if backend == nil || backend.baseGuardPrefix == "" || len(records) == 0 || len(records) > MaxPageGuardMotionBatch {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	w.compactMu.Lock()
	defer w.compactMu.Unlock()
	checks := []authoritykv.Check{w.memberCheck, w.topologyCheck}
	pages := make(map[string]motionPageValue)
	results := make([]Record, len(records))
	var previous foundation.EntityID
	for i, expected := range records {
		// Scoped motion uses sorted EntityIDs. Fail closed on duplicate or
		// unordered candidates without consuming any of their writes.
		id := expected.Authority.Entity
		if id <= previous {
			return nil, false, nil
		}
		previous = id
		result, kind, err := w.prepareMotionRecord(expected, now, step)
		if err != nil || kind != entity.Move || result.State.Version <= expected.tickBase.record.State.Version {
			return nil, false, nil
		}
		sample := expected.tickBase
		page := sample.compactPage
		if sample.physicalBase.Key != backend.physicalRecordKey(sample.key) || sample.physicalBase.Revision <= 0 ||
			page.check.Key != backend.pageKey(w.member.Node, id) ||
			page.baseGuard.Key != backend.baseGuardKey(w.member.Node, id) ||
			page.baseGuard.Revision < sample.physicalBase.Revision {
			return nil, false, nil
		}
		if tail := w.compactTail; tail.check.Key == page.check.Key && tail.check.Revision > page.check.Revision {
			if tail.baseGuard != page.baseGuard ||
				!unchangedCompactEntry(id, sample.physicalBase.Revision, page.page, tail.page) {
				return nil, false, nil
			}
			page = tail
		}
		current, found := pages[page.check.Key]
		if found {
			if current.check != page.check || current.baseGuard != page.baseGuard {
				return nil, false, nil
			}
		} else {
			if len(checks)+2+1 > maxMotionOperationsPerList {
				return nil, false, nil
			}
			checks = append(checks, page.check, page.baseGuard)
			current = page
			current.page.rows = slices.Clone(current.page.rows)
		}
		entry, err := compactEntry(sample.record, result, sample.physicalBase.Revision)
		if err != nil {
			return nil, false, nil
		}
		current.page.put(entry)
		pages[page.check.Key] = current
		results[i] = result
	}

	writes := make([]authoritykv.Write, 0, len(pages))
	for key, page := range pages {
		data, err := page.page.encode()
		if err != nil {
			return nil, false, nil
		}
		writes = append(writes, authoritykv.Write{Key: key, Data: data})
	}
	revision, err := w.commitCompactTransaction(ctx, checks, writes)
	if err != nil {
		if !errors.Is(err, authoritykv.ErrResultUnknown) &&
			(errors.Is(err, ErrConflict) || errors.Is(err, ErrMotionLimit)) {
			return nil, false, nil
		}
		return nil, false, err
	}

	tail := pages[records[len(records)-1].tickBase.compactPage.check.Key]
	tail.check.Revision = revision
	w.compactTail = tail
	for i, result := range results {
		result.Revision = revision
		if remember != nil {
			sample := records[i].tickBase
			w.rememberCompactVelocityProof(remember, sample.physicalBase, sample.compactPage.check, result)
		}
		results[i] = copyMotionRecord(result)
	}
	return results, true, nil
}
