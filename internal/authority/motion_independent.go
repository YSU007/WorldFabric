package authority

import (
	"context"
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// ErrMotionFence means the independent batch's shared member or topology
// compare failed. No row was written and the captured sample is fenced.
var ErrMotionFence = fmt.Errorf("%w: shared motion fence changed", ErrFenced)

var errIndependentMotionAck = fmt.Errorf("%w: inconsistent independent motion acknowledgement", authoritykv.ErrResultUnknown)

// IndependentMotionResult uses the input order for both Records and Applied.
// Skipped rows are zero records. A returned error exposes no row outcomes.
type IndependentMotionResult struct {
	Records    []Record
	Applied    []bool
	Readback   bool
	UsedRowCAS bool
}

// SupportsIndependentMotion reports whether the backend supports row CAS.
func (s *Store) SupportsIndependentMotion() bool {
	_, ok := s.kv.(authoritykv.RowCASStore)
	return ok
}

// CommitIndependent can commit a fenced subset of different movers in one
// storage revision. A known row conflict skips that step without resampling.
// A missing capability, a marker write, or a definite size rejection uses the
// existing flat motion transaction with the same captured state.
func (w *MotionWriter) CommitIndependent(ctx context.Context, records []Record, now time.Time, step time.Duration) (IndependentMotionResult, error) {
	batch, err := w.planMotion(records, now, step)
	if err != nil {
		return IndependentMotionResult{}, err
	}
	backend, supported := w.store.kv.(authoritykv.RowCASStore)
	if !supported || len(batch.writes) != len(batch.records) || len(batch.records) > authoritykv.MaxRowCAS {
		return w.commitIndependentFlat(ctx, batch)
	}
	fences := [2]authoritykv.Check{w.memberCheck, w.topologyCheck}
	rows := make([]authoritykv.RowCAS, len(batch.records))
	for i, write := range batch.writes {
		// The optional path only applies position steps, even if a
		// world-edge velocity stop would not need a work marker.
		if batch.records[i].State.Velocity == (foundation.Vec2{}) {
			return w.commitIndependentFlat(ctx, batch)
		}
		check := batch.checks[motionFenceChecks+i]
		rows[i] = authoritykv.RowCAS{Key: check.Key, Revision: check.Revision, Data: write.Data}
	}
	ack, err := backend.CompareAndPutRows(ctx, fences, rows)
	if err != nil {
		if ack.FencesMatched || ack.Revision != 0 || ack.Applied != nil {
			return IndependentMotionResult{UsedRowCAS: true}, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		if errors.Is(err, authoritykv.ErrTransactionLimit) && !errors.Is(err, authoritykv.ErrResultUnknown) {
			return w.commitIndependentFlat(ctx, batch)
		}
		return IndependentMotionResult{UsedRowCAS: true}, err
	}
	return acceptIndependentMotion(batch, ack)
}

func (w *MotionWriter) commitIndependentFlat(ctx context.Context, batch motionPlan) (IndependentMotionResult, error) {
	records, readback, err := w.commitMotionPlan(ctx, batch)
	if err != nil {
		return IndependentMotionResult{}, err
	}
	applied := make([]bool, len(records))
	for i := range applied {
		applied[i] = true
	}
	return IndependentMotionResult{Records: records, Applied: applied, Readback: readback}, nil
}

func acceptIndependentMotion(batch motionPlan, ack authoritykv.RowCASResult) (IndependentMotionResult, error) {
	result := IndependentMotionResult{UsedRowCAS: true}
	if !ack.FencesMatched {
		if ack.Revision != 0 || ack.Applied != nil {
			return result, errIndependentMotionAck
		}
		return result, ErrMotionFence
	}
	if len(ack.Applied) != len(batch.records) {
		return result, errIndependentMotionAck
	}
	fenceRevision := max(batch.checks[0].Revision, batch.checks[1].Revision)
	anyApplied := false
	for i, applied := range ack.Applied {
		if !applied {
			continue
		}
		anyApplied = true
		if ack.Revision <= fenceRevision || ack.Revision <= batch.records[i].Revision {
			return result, errIndependentMotionAck
		}
	}
	if !anyApplied && ack.Revision != 0 {
		return result, errIndependentMotionAck
	}
	result.Applied = ack.Applied
	result.Records = batch.records
	for i, record := range batch.records {
		if ack.Applied[i] {
			record := copyMotionRecord(record)
			record.Revision = ack.Revision
			result.Records[i] = record
		} else {
			result.Records[i] = Record{}
		}
	}
	return result, nil
}
