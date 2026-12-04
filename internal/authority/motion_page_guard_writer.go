package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	// MaxPageGuardMotionBatch bounds the default guarded candidate set.
	MaxPageGuardMotionBatch = 192
	// MaxLargePageGuardMotionBatch bounds the optional V2 candidate set.
	// Each transaction still has the existing comparison, write and byte limits.
	MaxLargePageGuardMotionBatch = 768
	// MaxSampledPageGuardMotionBatch bounds candidates for the sampled wide-page planner.
	MaxSampledPageGuardMotionBatch = 1536
)

// PageGuardBatchBoundary leaves a split tail page for the next batch. A caller
// needs this boundary when a pending input would change the split page's guard.
func (w *MotionWriter) PageGuardBatchBoundary(records []Record, next foundation.EntityID) int {
	end := len(records)
	backend := w.store.motionPages
	page := backend.pageGroup(next)
	for end > 0 && backend.pageGroup(records[end-1].Authority.Entity) == page {
		end--
	}
	return end
}

// TryCommitPageGuarded attempts one pure position batch from complete
// compact snapshots. A nil error with committed=false permits ordinary
// per-record CAS. All errors are terminal for the caller's presented batch.
func (w *MotionWriter) TryCommitPageGuarded(ctx context.Context, records []Record, now time.Time, step time.Duration,
	remember func(foundation.EntityID, MotionVelocityProof),
) ([]Record, bool, error) {
	return w.TryCommitPageGuardedInputs(ctx, records, nil, now, step, remember)
}

// MotionVelocityInput is an authenticated guarded command that may join the
// tick's existing fenced position commit.
type MotionVelocityInput struct {
	Key       CommandKey
	Command   entity.Command
	Condition entity.PublicUintCondition
	Plan      *GuardedVelocityPlan
}

// GuardedVelocityPlan contains the immutable input simulation for one sampled
// row in one Tick. It carries no permission to skip a transaction check.
type GuardedVelocityPlan struct {
	writer  *MotionWriter
	base    *tickBase
	now     time.Time
	step    time.Duration
	input   MotionVelocityInput
	next    Record
	receipt authoritykv.Write
	body    []byte
}

// EnableExtendedTickVelocityLimit raises the warm and cold guarded input
// admission to 28. Call during Worker startup before publishing the Store.
func (s *Store) EnableExtendedTickVelocityLimit() error {
	if s.motionPages == nil || !s.motionPages.wireV2 || s.motionPages.baseGuardPrefix == "" ||
		s.motionPages.pageWidth != WideMotionPageWidth {
		return ErrPlacementMode
	}
	s.motionPages.extendedVelocityLimit = true
	return nil
}

func (s *motionPageStore) guardedVelocityLimit() int {
	if s.extendedVelocityLimit {
		return mesh.ExtendedWideTickVelocityLimit
	}
	if s.wireV2 && s.pageWidth == WideMotionPageWidth {
		return mesh.WideTickVelocityLimit
	}
	return mesh.DefaultTickVelocityLimit
}

type motionGuardWritePage struct {
	motionPageValue
	moved       bool
	baseChanged bool
}

// EnableGuardedStops admits V2 kinematic stops under the existing work page
// guard. Call before using a Tick's writer.
func (w *MotionWriter) EnableGuardedStops() {
	w.guardedStops = w.store.motionPages != nil && w.store.motionPages.wireV2
}

// EnableGuardedOverlayPrune drops superseded overlays only from V2 pages
// already being rewritten by the same transaction. The observer receives
// the number of removed rows and encoded bytes on acknowledgement.
// Call before using the Tick's writer.
func (w *MotionWriter) EnableGuardedOverlayPrune(observe func(rows, bytes uint64)) {
	if w.store.motionPages != nil && w.store.motionPages.wireV2 {
		w.overlayPrunes = observe
	}
}

// AcceptsGuardedVelocityInput only classifies eligibility on the sampled row.
// A rejected input can follow the scalar path without entering a batch CAS.
func (w *MotionWriter) AcceptsGuardedVelocityInput(expected Record, input MotionVelocityInput, now time.Time, step time.Duration) bool {
	_, _, valid := w.checkGuardedVelocityInput(expected, input, now, step)
	return valid
}

func (w *MotionWriter) checkGuardedVelocityInput(expected Record, input MotionVelocityInput, now time.Time, step time.Duration) (Record, authoritykv.Write, bool) {
	result, kind, err := w.prepareMotionRecord(expected, now, step)
	if err != nil || kind != entity.Move || result.State.Version <= expected.tickBase.record.State.Version {
		return Record{}, authoritykv.Write{}, false
	}
	return w.planGuardedVelocityAndStep(expected.tickBase.record, input, now, step)
}

// PrepareGuardedVelocityInput classifies an input and retains its encoded
// payload for the budget and commit phases. The sampled row and the writer's
// deterministic movement constraint are fixed across those phases.
func (w *MotionWriter) PrepareGuardedVelocityInput(expected Record, input MotionVelocityInput, now time.Time, step time.Duration) (*GuardedVelocityPlan, bool) {
	next, receipt, valid := w.checkGuardedVelocityInput(expected, input, now, step)
	if !valid {
		return nil, false
	}
	body, err := json.Marshal(next)
	if err != nil {
		// Keep the original eligibility decision. The writer still handles
		// an encoding failure as a confirmed no-write for the selected batch.
		return nil, true
	}
	input.Plan = nil
	input.Command.Component.Data = bytes.Clone(input.Command.Component.Data)
	return &GuardedVelocityPlan{
		writer: w, base: expected.tickBase, now: now, step: step, input: input,
		next: next, receipt: receipt, body: body,
	}, true
}

func (w *MotionWriter) guardedVelocityWrites(base *tickBase, input MotionVelocityInput, now time.Time, step time.Duration) (Record, authoritykv.Write, []byte, bool) {
	if plan := input.Plan; plan != nil && plan.writer == w && plan.base == base &&
		plan.now == now && plan.step == step && plan.input.Key == input.Key &&
		plan.input.Condition == input.Condition && equalCommand(plan.input.Command, input.Command) &&
		(plan.input.Command.Component.Data == nil) == (input.Command.Component.Data == nil) &&
		math.Float64bits(plan.input.Command.Vector.X) == math.Float64bits(input.Command.Vector.X) &&
		math.Float64bits(plan.input.Command.Vector.Y) == math.Float64bits(input.Command.Vector.Y) {
		return plan.next, plan.receipt, plan.body, true
	}
	next, receipt, valid := w.planGuardedVelocityAndStep(base.record, input, now, step)
	if !valid {
		return Record{}, authoritykv.Write{}, nil, false
	}
	body, err := json.Marshal(next)
	return next, receipt, body, err == nil
}

// TryCommitPageGuardedInputs commits a bounded input cohort and Tick motion
// together. A successful input's receipt describes the state after the input
// and before the motion step. The physical base includes both operations.
func (w *MotionWriter) TryCommitPageGuardedInputs(ctx context.Context, records []Record, inputs []MotionVelocityInput, now time.Time, step time.Duration,
	remember func(foundation.EntityID, MotionVelocityProof),
) (updated []Record, committed bool, err error) {
	return w.tryCommitPageGuardedInputs(ctx, records, inputs, nil, now, step, remember)
}

func (w *MotionWriter) tryCommitPageGuardedInputs(ctx context.Context, records []Record, inputs []MotionVelocityInput,
	joined *fusedColdMotion, now time.Time, step time.Duration, remember func(foundation.EntityID, MotionVelocityProof),
) (updated []Record, committed bool, err error) {
	backend := w.store.motionPages
	if backend == nil || backend.baseGuardPrefix == "" || len(records) == 0 || len(inputs) > backend.guardedVelocityLimit() {
		return nil, false, nil
	}
	limit := MaxPageGuardMotionBatch
	if backend.wireV2 {
		limit = MaxLargePageGuardMotionBatch
		if w.sampledPageBudget {
			limit = MaxSampledPageGuardMotionBatch
		}
	}
	if len(records) > limit {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	w.compactMu.Lock()
	defer w.compactMu.Unlock()
	var pending map[foundation.EntityID]MotionVelocityInput
	if len(inputs) != 0 {
		pending = make(map[foundation.EntityID]MotionVelocityInput, len(inputs))
		for _, input := range inputs {
			id := input.Command.Target
			if _, duplicate := pending[id]; duplicate || id == 0 {
				return nil, false, nil
			}
			pending[id] = input
		}
	}
	checks := []authoritykv.Check{w.memberCheck, w.topologyCheck}
	pages := make(map[string]motionGuardWritePage)
	results := make([]Record, len(records))
	var writes []authoritykv.Write
	var baseWrites []compactGuardBaseWrite
	var baseReplacements []int
	var keepStops bool
	if w.compactGuardSample.cache != nil && len(inputs) != 0 {
		baseWrites = make([]compactGuardBaseWrite, 0, len(inputs))
	}
	matched := 0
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
		stopped := w.guardedStops && kind == entity.SetVelocity && result.State.Velocity == (foundation.Vec2{})
		if err != nil || (!stopped && kind != entity.Move) || result.State.Version <= expected.tickBase.record.State.Version {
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
			current.motionPageValue = page
		}

		input, hasInput := pending[id]
		if hasInput {
			// Ineligible inputs still run after the unmodified Tick through
			// the scalar path, including an input targeting a kinematic stop.
			if stopped {
				return nil, false, nil
			}
			next, receipt, body, ok := w.guardedVelocityWrites(sample, input, now, step)
			if !ok || len(checks)+2 > maxMotionOperationsPerList {
				return nil, false, nil
			}
			// No receipt may already exist for this command. A known reject
			// returns control to scalar replay/conflict handling.
			checks = append(checks, authoritykv.Check{Key: receipt.Key})
			writes = append(writes, receipt, authoritykv.Write{Key: sample.physicalBase.Key, Data: body})
			if baseWrites != nil {
				baseWrites = append(baseWrites, compactGuardBaseWrite{
					index: i, priorGuard: page.baseGuard.Revision, size: len(sample.physicalBase.Key) + len(body),
				})
			}
			current.baseChanged = true
			result = next
			matched++
		} else if stopped {
			base, marker, err := w.guardedStopWrites(result, sample.physicalBase.Key)
			if err != nil {
				return nil, false, err
			}
			writes = append(writes, base)
			if marker.Key != "" {
				writes = append(writes, marker)
			}
			if w.compactGuardSample.cache != nil {
				keepStop := w.rosterAck != nil && marker.Key != "" && stableWorkRow(result, w.member.Node)
				keepStops = keepStops || keepStop
				baseWrites = append(baseWrites, compactGuardBaseWrite{
					index: i, priorGuard: page.baseGuard.Revision, size: len(base.Key) + len(base.Data),
					stopped: keepStop,
				})
			}
			current.baseChanged = true
		} else {
			entry, err := compactEntry(sample.record, result, sample.physicalBase.Revision)
			if err != nil {
				return nil, false, nil
			}
			if !current.moved {
				current.page.rows = slices.Clone(current.page.rows)
				current.moved = true
			}
			current.page.put(entry)
		}
		if w.overlayPrunes != nil && (hasInput || stopped) {
			baseReplacements = append(baseReplacements, i)
		}
		pages[page.check.Key] = current
		results[i] = result
	}

	if matched != len(inputs) {
		return nil, false, nil
	}
	var prunedRows, prunedBytes uint64
	for _, i := range baseReplacements {
		record := records[i]
		key := record.tickBase.compactPage.check.Key
		page := pages[key]
		if !page.moved {
			continue
		}
		// Ordinary motion already copied this page. None of the
		// replacement rows has an overlay in the new revision.
		saved := page.page.removeSupersededV2Overlay(record.Authority.Entity, record.tickBase.physicalBase.Revision)
		if saved != 0 {
			prunedRows++
			prunedBytes += uint64(saved)
			pages[key] = page // Keep the acknowledged tail's exact slice length.
		}
	}
	var coldPlan preparedColdVelocity
	var coldProof *coldVelocityGuardRebase
	if joined != nil {
		coldPlan, coldProof, err = w.prepareFusedColdMotion(ctx, joined)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, authoritykv.ErrClusterChanged) {
				return nil, false, err
			}
			// Cold preparation is read-only. Preserve the original path.
			return nil, false, nil
		}
		if len(coldPlan.rows) == 0 {
			return nil, false, nil
		}
		for _, row := range coldPlan.rows {
			key := backend.pageKey(w.member.Node, row.Authority.Entity)
			witness := joined.pages[key]
			page, exists := pages[key]
			if !exists {
				page.motionPageValue = motionPageValue{check: witness.page, baseGuard: witness.guard}
			} else if page.check != witness.page || page.baseGuard != witness.guard {
				return nil, false, nil
			}
			page.baseChanged = true
			pages[key] = page
		}
	}
	for key, page := range pages {
		if page.moved {
			data, err := backend.encodePage(page.page)
			if err != nil {
				return nil, false, nil
			}
			writes = append(writes, authoritykv.Write{Key: key, Data: data})
		}
		if page.baseChanged {
			writes = append(writes, authoritykv.Write{Key: page.baseGuard.Key, Data: []byte{1}})
		}
	}
	var revision int64
	if joined != nil {
		revision, err = w.commitFusedColdMotion(ctx, checks, writes, coldPlan, coldProof)
	} else {
		revision, err = w.commitCompactTransactionForCluster(ctx, checks, writes, w.rosterAck, w.coldStops.clusterFor(pages))
	}
	if err != nil {
		w.store.noteLifecycleResult(err)
		if !errors.Is(err, authoritykv.ErrResultUnknown) &&
			(errors.Is(err, ErrConflict) || errors.Is(err, ErrMotionLimit)) {
			return nil, false, nil
		}
		return nil, false, err
	}
	w.observeCommittedMotion(ctx, records, results, revision, pending)
	w.coldStops.advance(pages, revision)

	tail := pages[records[len(records)-1].tickBase.compactPage.check.Key]
	if tail.moved {
		tail.check.Revision = revision
	}
	if tail.baseChanged {
		tail.baseGuard.Revision = revision
	}
	w.compactTail = tail.motionPageValue
	if prunedRows != 0 {
		w.overlayPrunes(prunedRows, prunedBytes)
	}
	if keepStops {
		w.rosterAck.confirmGuardedStopBases(revision, results, baseWrites)
	}
	if joined != nil {
		all := append(slices.Clip(results), coldPlan.rows...)
		for _, base := range coldProof.bases {
			base.index += len(results)
			baseWrites = append(baseWrites, base)
		}
		w.compactGuardSample.rebase(revision, all, baseWrites)
		joined.rows = coldPlan.rows
		for i, row := range joined.rows {
			row.Revision = revision
			joined.rows[i] = copyMotionRecord(row)
		}
	} else if len(baseWrites) != 0 {
		w.compactGuardSample.rebase(revision, results, baseWrites)
	}
	for i, result := range results {
		result.Revision = revision
		if _, input := pending[result.Authority.Entity]; remember != nil && !input && supportsCompactMotion(result) {
			sample := records[i].tickBase
			w.rememberCompactVelocityProof(remember, sample.physicalBase, sample.compactPage.check, result)
		}
		results[i] = copyMotionRecord(result)
	}
	return results, true, nil
}

func (w *MotionWriter) guardedStopWrites(result Record, physicalKey string) (base, marker authoritykv.Write, err error) {
	data, err := json.Marshal(result)
	if err != nil {
		return base, marker, err
	}
	base = authoritykv.Write{Key: physicalKey, Data: data}
	if refreshWorkRow(result) {
		marker = authoritykv.Write{Key: w.store.workKey(result.Authority.Node, result.Authority.Entity), Data: workIndexV1}
	}
	return base, marker, nil
}

func (w *MotionWriter) planGuardedVelocityAndStep(current Record, input MotionVelocityInput, now time.Time,
	step time.Duration,
) (Record, authoritykv.Write, bool) {
	command := input.Command
	key, valid := canonicalKey(input.Key)
	if !valid || command.Target != current.Authority.Entity || command.Kind != entity.SetVelocity ||
		command.Validate() != nil || input.Condition.Validate() != nil || len(current.Timers) != 0 ||
		current.Migration != nil || input.Condition.Check(current.State) != nil || command.Vector == (foundation.Vec2{}) {
		return Record{}, authoritykv.Write{}, false
	}
	r := current
	if err := r.State.ApplyKinematics(command); err != nil || validateResolvedUpdate(current, Update{State: r.State}) != nil {
		return Record{}, authoritykv.Write{}, false
	}
	move, ok := w.plan(r, now, step)
	if !ok || move.Kind != entity.Move {
		return Record{}, authoritykv.Write{}, false
	}
	receipt, err := w.store.completeVelocityReceipt(authoritykv.Write{Key: w.store.receiptKey(command.Target, key.ID)}, key, r, &command)
	if err != nil {
		return Record{}, authoritykv.Write{}, false
	}
	beforeStep := r.State.Version
	// The acknowledged warm batch exposes the receipt version as the final
	// version minus this single Move. Cold inputs have no subsequent step.
	if err := r.State.ApplyKinematics(move); err != nil || r.State.Version != beforeStep+1 {
		return Record{}, authoritykv.Write{}, false
	}
	if len(r.State.Components) == 0 {
		r.State.Components = nil
	}
	return r, receipt, true
}
