package authority

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type fusedColdMotion struct {
	inputs []MotionVelocityInput
	rows   []Record
	pages  map[string]coldVelocityStopPage
}

// TryCommitPageGuardedWithCold combines a guarded movement batch and an
// cohort of stationary starts. It uses the same cold exact read as the
// independent path when the Tick has no retained Stop witness. A cold
// start takes its first movement step next Tick. An explicit rejection
// leaves both original paths available.
func (w *MotionWriter) TryCommitPageGuardedWithCold(ctx context.Context, records []Record, warm, cold []MotionVelocityInput,
	now time.Time, step time.Duration, remember func(foundation.EntityID, MotionVelocityProof),
) (moved, started []Record, committed bool, err error) {
	if backend := w.store.motionPages; backend == nil || len(cold) == 0 || len(warm)+len(cold) > backend.guardedVelocityLimit() {
		return nil, nil, false, nil
	}
	joined := fusedColdMotion{inputs: cold}
	moved, committed, err = w.tryCommitPageGuardedInputs(ctx, records, warm, &joined, now, step, remember)
	return moved, joined.rows, committed, err
}

// Called with the writer lock. The identified fetch is restricted to one
// complete cold cohort. It precedes, rather than follows, the movement CAS.
func (w *MotionWriter) prepareFusedColdMotion(ctx context.Context, joined *fusedColdMotion) (preparedColdVelocity, *coldVelocityGuardRebase, error) {
	if w.rosterAck == nil || w.compactTail.check.Key != "" {
		return preparedColdVelocity{}, nil, nil
	}
	store := w.store
	actor := memberIdentity(w.member)
	keys, pages, canonical, valid := store.coldVelocityInputs(actor, joined.inputs)
	if !valid || !FitsWideColdVelocityCohort(len(joined.inputs), len(pages)) {
		return preparedColdVelocity{}, nil, nil
	}
	cell, revision := w.member.Cell, w.topologyCheck.Revision
	if w.coldStops != nil {
		snapshot, proof := w.coldStops.snapshot(store, w, actor, cell, revision, joined.inputs, pages)
		if proof != nil {
			joined.pages = w.coldStops.pages
			plan, err := store.prepareColdVelocity(ctx, actor, cell, revision, joined.inputs, canonical, snapshot, proof, w)
			return plan, proof, err
		}
	}
	backend := store.motionPages
	addresses, _, err := backend.recordAddresses(keys)
	if err != nil {
		return preparedColdVelocity{}, nil, err
	}
	values, proof, err := backend.readColdVelocitySnapshot(ctx, actor, addresses, pages, w.rosterAck, &w.compactGuardSample, false)
	if proof == nil || err != nil {
		return preparedColdVelocity{}, nil, err
	}
	snapshot, err := backend.projectSnapshot(keys, addresses, pages, values)
	if errors.Is(err, errMotionPageLocationChanged) {
		return preparedColdVelocity{}, nil, nil
	}
	if err != nil {
		return preparedColdVelocity{}, nil, err
	}
	guards := backend.workBaseGuardRevisions(values, len(pages))
	proof.guards = make(map[uint64]authoritykv.Check, len(pages))
	joined.pages = make(map[string]coldVelocityStopPage, len(pages))
	for key, id := range pages {
		page := snapshot.pages[key]
		guardKey := backend.baseGuardKey(actor.Node, id)
		guard := authoritykv.Check{Key: guardKey, Revision: guards[guardKey]}
		if guard.Revision <= 0 || page.check.Key != key {
			return preparedColdVelocity{}, nil, nil
		}
		proof.guards[backend.pageGroup(id)] = guard
		joined.pages[key] = coldVelocityStopPage{page: page.check, guard: guard}
	}
	if !guardedColdBaseMatches(snapshot, backend, proof.guards) {
		return preparedColdVelocity{}, nil, nil
	}
	plan, err := store.prepareColdVelocity(ctx, actor, cell, revision, joined.inputs, canonical, snapshot, proof, nil)
	return plan, proof, err
}

func guardedColdBaseMatches(snapshot motionPageSnapshot, backend *motionPageStore, guards map[uint64]authoritykv.Check) bool {
	for _, row := range snapshot.records {
		if row.base.Revision <= 0 || row.base.Revision > guards[backend.pageGroup(row.effective.Authority.Entity)].Revision {
			return false
		}
	}
	return true
}

// Only physical base guard puts can be shared by the hot and cold plans.
// Every other duplicate write means the separate paths are necessary.
func (w *MotionWriter) commitFusedColdMotion(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	plan preparedColdVelocity, proof *coldVelocityGuardRebase,
) (int64, error) {
	revisions := make(map[string]int64, len(checks)+len(plan.checks)+len(proof.guards))
	for _, check := range checks {
		revisions[check.Key] = check.Revision
	}
	for _, guard := range proof.guards {
		plan.checks = append(plan.checks, guard)
	}
	for _, check := range plan.checks {
		if revision, exists := revisions[check.Key]; exists {
			if revision != check.Revision {
				return 0, ErrConflict
			}
			continue
		}
		revisions[check.Key] = check.Revision
		checks = append(checks, check)
	}
	byKey := make(map[string]authoritykv.Write, len(writes)+len(plan.writes))
	for _, write := range writes {
		byKey[write.Key] = write
	}
	for _, write := range plan.writes {
		if prior, exists := byKey[write.Key]; exists {
			if !strings.HasPrefix(write.Key, w.store.motionPages.baseGuardPrefix) || prior.Delete || write.Delete ||
				prior.LeaseID != 0 || write.LeaseID != 0 || !bytes.Equal(prior.Data, []byte{1}) || !bytes.Equal(write.Data, []byte{1}) {
				return 0, ErrConflict
			}
			continue
		}
		byKey[write.Key] = write
		writes = append(writes, write)
	}
	stamps, err := w.store.workRosterStampWrites(writes)
	if err != nil {
		return 0, err
	}
	if len(writes)+len(stamps) > maxMotionOperationsPerList {
		return 0, ErrMotionLimit
	}
	encoded := 0
	for _, check := range checks {
		encoded += len(check.Key)
	}
	for _, write := range writes {
		encoded += len(write.Key) + len(write.Data)
	}
	for _, stamp := range stamps {
		encoded += len(stamp.Key) + len(stamp.Data)
	}
	handled, revision, err := w.store.tryRosterWriteAfter(ctx, w.rosterAck, checks, writes, stamps, encoded, true, proof.observed)
	if !handled {
		return 0, ErrConflict
	}
	return revision, err
}
