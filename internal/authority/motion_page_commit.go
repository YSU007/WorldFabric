package authority

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// FittingBatch returns the prefix that fits the known comparison budget.
func (w *MotionWriter) FittingBatch(records []Record) int {
	backend := w.store.motionPages
	if backend == nil {
		return len(records)
	}
	var previous uint64
	cost := motionFenceChecks + 1 // Member, topology and placement mode.
	for i, record := range records {
		group := backend.pageGroup(record.Authority.Entity)
		cost++
		// Scoped ticks pass sorted IDs. A repeated nonadjacent group
		// can only reduce the actual comparison count.
		if i == 0 || group != previous {
			cost++
		}
		if cost > maxMotionOperationsPerList {
			return i
		}
		previous = group
	}
	return len(records)
}

func (w *MotionWriter) commitCompactMotion(ctx context.Context, records []Record, now time.Time, step time.Duration,
	remember func(foundation.EntityID, MotionVelocityProof),
) ([]Record, bool, error) {
	// Serialize compact batches from one tick writer to publish only known
	// page revisions. Other writers remain fenced by the physical CAS.
	w.compactMu.Lock()
	defer w.compactMu.Unlock()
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
	var guardsWritten map[string]struct{}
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
			if backend.baseGuardPrefix != "" {
				if guardsWritten == nil {
					guardsWritten = make(map[string]struct{})
				}
				key := backend.baseGuardKey(w.member.Node, result.Authority.Entity)
				if _, found := guardsWritten[key]; !found {
					writes = append(writes, authoritykv.Write{Key: key, Data: []byte{1}})
					guardsWritten[key] = struct{}{}
				}
			}
		}
		if refreshWorkRow(result) {
			writes = append(writes, authoritykv.Write{Key: store.workKey(result.Authority.Node, result.Authority.Entity), Data: workIndexV1})
		}
	}
	for key, changed := range touched {
		if changed {
			data, err := backend.encodePage(snapshot.pages[key].page)
			if err != nil {
				return nil, false, err
			}
			writes = append(writes, authoritykv.Write{Key: key, Data: data})
		}
	}
	revision, err := w.commitCompactTransaction(ctx, checks, writes, nil)
	if err != nil {
		store.noteLifecycleResult(err)
		return nil, false, err
	}
	w.observeCommittedMotion(ctx, records, results, revision, nil)
	// Scoped work is in ID order. Only the trailing page can also hold
	// rows from the next batch, so keep at most that acknowledged page.
	tail := snapshot.records[keys[len(keys)-1]].page.check.Key
	if touched[tail] {
		page := snapshot.pages[tail]
		page.check.Revision = revision
		if _, changed := guardsWritten[page.baseGuard.Key]; changed {
			page.baseGuard.Revision = revision
		}
		w.compactTail = page
	} else if w.compactTail.check.Key != tail {
		w.compactTail = motionPageValue{}
	}
	for i, result := range results {
		result.Revision = revision
		if positions[i] && remember != nil {
			current := snapshot.records[keys[i]]
			w.rememberCompactVelocityProof(remember, current.base, current.page.check, result)
		}
		results[i] = copyMotionRecord(result)
	}
	return results, false, nil
}

func (w *MotionWriter) commitCompactTransaction(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write, roster *rosterWriteCursor,
) (int64, error) {
	return w.commitCompactTransactionForCluster(ctx, checks, writes, roster, 0)
}

func (w *MotionWriter) commitCompactTransactionForCluster(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write, roster *rosterWriteCursor, cluster uint64,
) (int64, error) {
	store := w.store
	encodedBytes := 0
	floor := store.placementWriteFence.Revision
	for _, check := range checks {
		encodedBytes += len(check.Key)
		floor = max(floor, check.Revision)
	}
	for _, write := range writes {
		encodedBytes += len(write.Key) + len(write.Data)
	}
	stamps, err := store.workRosterStampWrites(writes)
	if err != nil {
		return 0, err
	}
	for _, stamp := range stamps {
		encodedBytes += len(stamp.Key) + len(stamp.Data)
	}
	budgetBytes := encodedBytes
	if store.motionPages.extendedVelocityLimit {
		budgetBytes += len(store.placementWriteFence.Key)
		if len(checks)+1 > maxMotionOperationsPerList {
			return 0, ErrMotionLimit
		}
	}
	if len(writes)+len(stamps) > maxMotionOperationsPerList || budgetBytes > maxMotionBytes {
		return 0, ErrMotionLimit
	}
	if w.compactLineage != nil {
		if err := w.compactLineage.err(); err != nil {
			return 0, err
		}
	}
	if handled, revision, err := store.tryRosterWrite(ctx, roster, checks, writes, stamps, encodedBytes, false); handled {
		return revision, err
	}

	backend := store.kv
	if store.motionPages.baseGuardPrefix != "" {
		// This writer has translated all motion keys and covers every
		// direct physical base mutation with its own guard write.
		backend = store.motionPages.revisions
	}
	if cluster != 0 {
		scoped, ok := backend.(authoritykv.ClusterRevisionStore)
		if !ok {
			return 0, authoritykv.ErrInvalid
		}
		backend = clusterMotionRevisionStore{Store: backend, scoped: scoped, cluster: cluster}
	}
	applied, revision, err := store.transactAuthorityUsing(ctx, backend, checks, nil, writes, true)
	if err != nil {
		if cluster != 0 && errors.Is(err, authoritykv.ErrClusterChanged) {
			if w.compactLineage != nil {
				err = errors.Join(err, w.compactLineage.reject())
			}
			return 0, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		if applied || revision != 0 {
			return 0, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		if errors.Is(err, authoritykv.ErrTransactionLimit) && !errors.Is(err, authoritykv.ErrResultUnknown) {
			return 0, errors.Join(ErrMotionLimit, err)
		}
		return 0, err
	}
	if !applied && revision == 0 {
		return 0, w.failedCompare(ctx)
	}
	if !applied || revision <= floor {
		return 0, authoritykv.ErrResultUnknown
	}
	return revision, nil
}

type clusterMotionRevisionStore struct {
	authoritykv.Store
	scoped  authoritykv.ClusterRevisionStore
	cluster uint64
}

func (s clusterMotionRevisionStore) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	return s.scoped.TransactRevisionForCluster(ctx, s.cluster, checks, writes)
}

func (w *MotionWriter) rememberCompactVelocityProof(remember func(foundation.EntityID, MotionVelocityProof),
	base, page authoritykv.Check, result Record,
) {
	if result.Revision == math.MaxInt64 || result.Migration != nil || len(result.Timers) != 0 ||
		result.State.Velocity == (foundation.Vec2{}) {
		return
	}
	// Velocity CAS still checks this entity's exact physical base and the
	// freshly acknowledged motion page.
	page.Revision = result.Revision
	remember(result.Authority.Entity, MotionVelocityProof{writer: w, compact: &motionRecordValue{
		base: base, page: motionPageValue{check: page}, effective: result,
	}})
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
		if latest := w.compactTail; latest.check.Key == page.check.Key && latest.check.Revision > page.check.Revision {
			if !unchangedCompactEntry(base.record.Authority.Entity, base.physicalBase.Revision, page.page, latest.page) {
				return motionPageSnapshot{}, w.failedCompare(ctx)
			}
			page = latest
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
	read := w.compactRead
	if read == nil {
		read = backend.raw.GetMany
	}
	rows, err := backend.readPagesAndKeys(ctx, addresses, groups, read)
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

// A locally acknowledged sibling write can advance the page revision while
// leaving this entity's exact overlay entry and physical base untouched.
func unchangedCompactEntry(id foundation.EntityID, baseRevision int64, before, after compactMotionPage) bool {
	old, _ := before.lookup(id)
	current, _ := after.lookup(id)
	if old.baseRevision > baseRevision || current.baseRevision > baseRevision {
		return false
	}
	if old.baseRevision == baseRevision || current.baseRevision == baseRevision {
		return old == current &&
			math.Float64bits(old.position.X) == math.Float64bits(current.position.X) &&
			math.Float64bits(old.position.Y) == math.Float64bits(current.position.Y)
	}
	return true
}
