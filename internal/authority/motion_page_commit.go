package authority

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func (w *MotionWriter) commitCompactMotion(ctx context.Context, records []Record, now time.Time, step time.Duration) ([]Record, bool, error) {
	store := w.store
	backend := store.motionPages
	keys := make([]string, len(records))
	groups := make(map[string]foundation.EntityID)
	results := make([]Record, len(records))
	positions := make([]bool, len(records))
	seen := make(map[foundation.EntityID]struct{}, len(records))
	for i, expected := range records {
		result, kind, err := w.prepareMotionRecord(expected, now, step)
		if err != nil {
			return nil, false, err
		}
		id := result.Authority.Entity
		if _, duplicate := seen[id]; duplicate {
			return nil, false, ErrMotionRecord
		}
		seen[id] = struct{}{}
		keys[i] = store.recordKey(id)
		groups[backend.pageKey(w.member.Node, id)] = id
		results[i] = result
		positions[i] = kind == entity.Move && result.State.Version > expected.tickBase.record.State.Version
	}
	if len(records)+len(groups)+motionFenceChecks+1 > maxMotionOperationsPerList {
		return nil, false, ErrMotionLimit
	}
	snapshot, err := w.compactMotionSnapshot(ctx, records, keys, groups)
	if err != nil {
		return nil, false, err
	}

	checks := []authoritykv.Check{w.memberCheck, w.topologyCheck}
	writes := make([]authoritykv.Write, 0, len(groups))
	touched := make(map[string]bool, len(groups))
	for i, key := range keys {
		current, found := snapshot.records[key]
		expected := records[i]
		if !found || current.effective.Revision != expected.Revision ||
			current.effective.Authority != expected.Authority || current.effective.Fencing != expected.Fencing {
			return nil, false, w.failedCompare(ctx)
		}
		pageKey := current.page.check.Key
		checks = append(checks, current.base)
		if _, checked := touched[pageKey]; !checked {
			checks = append(checks, current.page.check)
			touched[pageKey] = false
		}

		result := results[i]
		if positions[i] {
			entry, err := compactEntry(current.effective, result, current.base.Revision)
			if err != nil {
				return nil, false, err
			}
			page := snapshot.pages[pageKey]
			if !touched[pageKey] {
				page.page.rows = slices.Clone(page.page.rows)
			}
			page.page.put(entry)
			snapshot.pages[pageKey] = page
			touched[pageKey] = true
		} else {
			// Stops update velocity, and a rounded no-op preserves the
			// ordinary full-row acknowledgement semantics.
			data, err := json.Marshal(result)
			if err != nil {
				return nil, false, err
			}
			writes = append(writes, authoritykv.Write{Key: current.base.Key, Data: data})
		}
		if refreshWorkRow(result) {
			writes = append(writes, authoritykv.Write{Key: store.workKey(result.Authority.Node, result.Authority.Entity), Data: workIndexV1})
		}
	}
	for key, changed := range touched {
		if changed {
			data, err := snapshot.pages[key].page.encode()
			if err != nil {
				return nil, false, err
			}
			writes = append(writes, authoritykv.Write{Key: key, Data: data})
		}
	}
	encodedBytes := 0
	floor := store.placementWriteFence.Revision
	for _, check := range checks {
		encodedBytes += len(check.Key)
		floor = max(floor, check.Revision)
	}
	for _, write := range writes {
		encodedBytes += len(write.Key) + len(write.Data)
	}
	if len(writes) > maxMotionOperationsPerList || encodedBytes > maxMotionBytes {
		return nil, false, ErrMotionLimit
	}

	applied, revision, err := store.transactRevision(ctx, checks, nil, writes)
	if err != nil {
		if applied || revision != 0 {
			return nil, false, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		if errors.Is(err, authoritykv.ErrTransactionLimit) && !errors.Is(err, authoritykv.ErrResultUnknown) {
			return nil, false, errors.Join(ErrMotionLimit, err)
		}
		return nil, false, err
	}
	if !applied && revision == 0 {
		return nil, false, w.failedCompare(ctx)
	}
	if !applied || revision <= floor {
		return nil, false, authoritykv.ErrResultUnknown
	}
	for i := range results {
		results[i] = copyMotionRecord(results[i])
		results[i].Revision = revision
	}
	return results, false, nil
}

// Scoped work reads can provide the exact base and page that were sampled.
// When a page changed between two chunks, take a common snapshot before CAS.
func (w *MotionWriter) compactMotionSnapshot(ctx context.Context, records []Record, keys []string,
	groups map[string]foundation.EntityID,
) (motionPageSnapshot, error) {
	snapshot := motionPageSnapshot{records: make(map[string]motionRecordValue, len(keys)),
		pages: make(map[string]motionPageValue, len(groups))}
	for i, key := range keys {
		base := records[i].tickBase
		page := base.compactPage
		if base.physicalBase.Key == "" || page.check.Key == "" {
			break
		}
		if prev, found := snapshot.pages[page.check.Key]; found && prev.check != page.check {
			break
		}
		snapshot.pages[page.check.Key] = page
		snapshot.records[key] = motionRecordValue{base: base.physicalBase, page: page, effective: base.record}
	}
	if len(snapshot.records) == len(keys) {
		return snapshot, nil
	}

	// Other callers, such as the canonical scan, provide only logical
	// revisions. The expected owner supplies selectors for one exact read.
	backend := w.store.motionPages
	addresses, _, err := backend.recordAddresses(keys)
	if err != nil {
		return motionPageSnapshot{}, errors.Join(ErrMotionRecord, err)
	}
	rows, err := backend.readPagesAndKeys(ctx, addresses, groups)
	if errors.Is(err, authoritykv.ErrReadLimit) {
		return motionPageSnapshot{}, errors.Join(ErrMotionLimit, err)
	}
	if err != nil {
		return motionPageSnapshot{}, err
	}
	snapshot, err = backend.projectSnapshot(keys, addresses, groups, rows)
	if errors.Is(err, errMotionPageLocationChanged) {
		return motionPageSnapshot{}, w.failedCompare(ctx)
	}
	return snapshot, err
}
