package authority

import (
	"context"
	"errors"
	"sync"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	standbyWindowPages = 6
	// Keep the number of source markers between durable checkpoints
	// independent of the number of concurrent transactions.
	standbyCheckpointMarkers = 1152
	standbyWindowBatchSize   = 36
	standbyWindowMarkerLimit = standbyWindowPages * standbyWindowBatchSize
	standbyWindowOperations  = 120
)

// scanStandbyWindow stages disjoint batches of a lost source under the same
// durable progress revision. The reservation blocks new work on that source.
// Settlements by Ready targets can remove source markers; staging never adds
// one. Each accepted transaction moves authority and deletes the source marker
// atomically. An interrupted window can resume from the old cursor.
func (s *Store) scanStandbyWindow(ctx context.Context, live topologySnapshot, member mesh.Member,
	progress *standbyRecovery, checks []authoritykv.Check, timing *standbyTiming,
) (int64, error) {
	recovery := *progress
	start := time.Now()
	defer func() { timing.window += time.Since(start) }()
	// The fenced source scope can only shrink. Read one bounded marker set
	// and refresh physical record proofs as each window is staged.
	markers, more, err := authoritykv.ReadPage(ctx, s.kv, s.workPrefix(recovery.Failed),
		recovery.After, standbyCheckpointMarkers)
	timing.markers += time.Since(start)
	timing.markerReads++
	if err != nil {
		return 0, err
	}
	for first := 0; first < len(markers); first += standbyWindowMarkerLimit {
		window := markers[first:min(first+standbyWindowMarkerLimit, len(markers))]
		if err := s.stageStandbyWindow(ctx, live, member, recovery, checks, window, timing); err != nil {
			return 0, err
		}
	}
	// Every acknowledged entity transfer deletes its source marker. If a
	// window failed, the previous cursor remains safe to resume.
	if len(markers) != 0 {
		recovery.After = markers[len(markers)-1].Key
	}
	if !more {
		recovery.finishScanScope()
	}
	write, err := s.standbyRecoveryWrite(recovery)
	if err != nil {
		return 0, err
	}
	checkpoint := time.Now()
	applied, revision, err := s.transactAuthority(ctx, checks, nil, []authoritykv.Write{write}, true)
	timing.checkpoint += time.Since(checkpoint)
	if err != nil {
		return 0, err
	}
	if !applied {
		return 0, ErrConflict
	}
	*progress = recovery
	return revision, nil
}

func (s *Store) stageStandbyWindow(ctx context.Context, live topologySnapshot, member mesh.Member,
	recovery standbyRecovery, checks []authoritykv.Check, markers []authoritykv.Value, timing *standbyTiming,
) error {
	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	var stats [standbyWindowPages]standbyTiming
	var failed [standbyWindowPages]error
	for i, first := 0, 0; first < len(markers); i, first = i+1, first+standbyWindowBatchSize {
		batch := markers[first:min(first+standbyWindowBatchSize, len(markers))]
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := s.stageStandbyMarkerBatch(batchCtx, live, member, recovery, checks, batch, &stats[i]); err != nil {
				failed[i] = err
				cancel()
			}
		}()
	}
	workers.Wait()

	// Join every worker before deciding whether this cursor can advance.
	var failures []error
	for i, delta := range stats {
		timing.records += delta.records
		timing.stage += delta.stage
		timing.commit += delta.commit
		timing.recordReads += delta.recordReads
		timing.stageAttempts += delta.stageAttempts
		timing.commitAttempts += delta.commitAttempts
		timing.acknowledgedPages += delta.acknowledgedPages
		timing.preparedRows += delta.preparedRows
		timing.budgetSplits += delta.budgetSplits
		if failed[i] != nil {
			failures = append(failures, failed[i])
		}
	}
	return errors.Join(failures...)
}

func (s *Store) stageStandbyMarkerBatch(ctx context.Context, live topologySnapshot, member mesh.Member,
	recovery standbyRecovery, checks []authoritykv.Check, markers []authoritykv.Value, timing *standbyTiming,
) error {
	start := time.Now()
	proofs := make(map[string]motionRecordValue, len(markers))
	rows, err := s.readStandbyMarkers(ctx, recovery.Failed, markers, proofs)
	timing.records += time.Since(start)
	timing.recordReads++
	if err != nil {
		return err
	}
	return s.stageStandbyBatch(ctx, live, member, recovery, checks, rows, proofs, timing)
}

func (s *Store) stageStandbyBatch(ctx context.Context, live topologySnapshot, member mesh.Member,
	recovery standbyRecovery, base []authoritykv.Check, rows []recordPageRow,
	proofs map[string]motionRecordValue, timing *standbyTiming,
) error {
	start := time.Now()
	timing.stageAttempts++
	checks, writes, planned, err := s.stageStandbyRecords(ctx, live, member, recovery, base, rows, proofs)
	if err != nil || len(writes) == 0 {
		timing.stage += time.Since(start)
		return err
	}
	applied, _, err := s.commitStandbyPage(ctx, checks, writes, len(rows) == 1, proofs, standbyWindowOperations, timing)
	timing.stage += time.Since(start)
	if len(rows) > 1 && !errors.Is(err, authoritykv.ErrResultUnknown) &&
		(errors.Is(err, ErrTopologyLimit) || errors.Is(err, authoritykv.ErrTransactionLimit)) {
		timing.budgetSplits++
		middle := len(rows) / 2
		if err := s.stageStandbyBatch(ctx, live, member, recovery, base, rows[:middle], proofs, timing); err != nil {
			return err
		}
		return s.stageStandbyBatch(ctx, live, member, recovery, base, rows[middle:], proofs, timing)
	}
	if err != nil {
		return err
	}
	if !applied {
		return ErrConflict
	}
	s.recordHandoffOutcome(Aborted, planned.aborted)
	timing.acknowledgedPages++
	timing.preparedRows += planned.prepared
	return nil
}
