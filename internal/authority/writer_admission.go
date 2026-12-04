package authority

import (
	"context"
	"fmt"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/telemetry"
)

// ErrPlacementMode indicates that the Store's pinned namespace write mode
// differs from the stored marker.
var ErrPlacementMode = fmt.Errorf("%w: namespace placement write mode changed", ErrFenced)

const placementModeKeySuffix = "placement-mode"

func (s *Store) placementModeKey() string {
	return s.placementWriteFence.Key
}

func (s *Store) checkPlacementMode(ctx context.Context) error {
	check, err := s.checkAt(ctx, s.placementModeKey())
	if err != nil {
		return err
	}
	if check.Revision != s.placementWriteFence.Revision {
		return ErrPlacementMode
	}
	return nil
}

func (s *Store) transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	applied, _, err := s.transactAuthority(ctx, checks, nil, writes, false)
	return applied, err
}

// transactRevision uses the write acknowledgement when supported. Value
// comparisons always require the backend's atomic value-revision variant.
func (s *Store) transactRevision(ctx context.Context, checks []authoritykv.Check, values []authoritykv.ValueCheck,
	writes []authoritykv.Write,
) (bool, int64, error) {
	return s.transactAuthority(ctx, checks, values, writes, true)
}

// transactAuthority is the Store's only write boundary. The raw backend
// remains available for scoped, paged, leased and revision-hinted reads.
// The single shared comparison uses the backend headroom reserved by the
// topology, migration and motion payload budgets.
func (s *Store) transactAuthority(ctx context.Context, checks []authoritykv.Check, values []authoritykv.ValueCheck,
	writes []authoritykv.Write, wantRevision bool,
) (bool, int64, error) {
	return s.transactAuthorityUsing(ctx, s.kv, checks, values, writes, wantRevision)
}

// transactAuthorityUsing also admits already translated compact-record
// transactions to the raw backend. The namespace fence is always here.
func (s *Store) transactAuthorityUsing(ctx context.Context, store authoritykv.Store, checks []authoritykv.Check,
	values []authoritykv.ValueCheck, writes []authoritykv.Write, wantRevision bool,
) (bool, int64, error) {
	stamps, err := s.workRosterStampWrites(writes)
	if err != nil {
		return false, 0, err
	}
	writes = append(writes, stamps...)
	checks = append(checks, s.placementWriteFence)
	var applied bool
	var revision int64
	txnCtx, end := telemetry.StartWorkerSpan(ctx, "authority.transaction")
	timing := s.storageTiming.Load()
	var storageStarted time.Time
	if timing != nil {
		storageStarted = time.Now()
	}
	if len(values) != 0 {
		backend, ok := store.(authoritykv.ValueRevisionStore)
		if !ok {
			end(authoritykv.ErrInvalid)
			return false, 0, authoritykv.ErrInvalid
		}
		applied, revision, err = backend.TransactValueRevision(txnCtx, checks, values, writes)
	} else if backend, ok := store.(authoritykv.RevisionStore); wantRevision && ok {
		applied, revision, err = backend.TransactRevision(txnCtx, checks, writes)
	} else {
		applied, err = store.Transact(txnCtx, checks, writes)
	}
	if timing != nil {
		timing.observe(time.Since(storageStarted), err)
	}
	end(err)
	// Only a known comparison rejection can be classified by reading the
	// marker. Preserve backend acknowledgements and ambiguous results.
	if !applied && revision == 0 && err == nil {
		err = s.checkPlacementMode(ctx)
	}
	return applied, revision, err
}
