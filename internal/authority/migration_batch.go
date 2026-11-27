package authority

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authoritykv"
)

// MaxHandoffBatch bounds the work included in a single handoff transition.
const MaxHandoffBatch = 12

const (
	maxHandoffBatchOperations = 96
	maxHandoffBatchBytes      = 768 << 10
)

// ErrHandoffBatchLimit leaves the write unattempted and allows scalar handoff.
var ErrHandoffBatchLimit = errors.New("handoff batch exceeds limits or is unsupported by the authority store")

func (s *Store) readHandoffBatch(ctx context.Context, keys ...string) (*exactRead, error) {
	if _, ok := s.kv.(authoritykv.RevisionStore); !ok {
		return nil, ErrHandoffBatchLimit
	}
	reads := &exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return nil, err
	}
	for _, key := range keys {
		if _, loaded := reads.values[key]; !loaded {
			return nil, ErrHandoffBatchLimit
		}
	}
	return reads, nil
}

var errHandoffBatchCompareFailed = errors.New("handoff batch compare failed")

func (s *Store) writeHandoffBatch(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write, records []Record, changed []int) ([]Record, error) {
	result, err := s.tryWriteHandoffBatch(ctx, checks, writes, records, changed)
	if err == errHandoffBatchCompareFailed {
		err = ErrConflict
	}
	return result, err
}

func (s *Store) tryWriteHandoffBatch(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write, records []Record, changed []int) ([]Record, error) {
	if len(changed) == 0 {
		return records, nil
	}
	backend, ok := s.kv.(authoritykv.RevisionStore)
	if !ok {
		return nil, ErrHandoffBatchLimit
	}
	// Members and topology share a fence across the batch. Every record
	// revision must still participate in the same transaction.
	revisions := make(map[string]int64, len(checks))
	distinct := checks[:0]
	total := 0
	for _, check := range checks {
		if previous, found := revisions[check.Key]; found {
			if previous != check.Revision {
				return nil, ErrConflict
			}
			continue
		}
		revisions[check.Key] = check.Revision
		distinct = append(distinct, check)
		total += len(check.Key)
	}
	payloads := make(map[string][]byte, len(writes))
	for _, write := range writes {
		total += len(write.Key) + len(write.Data)
		payloads[write.Key] = write.Data
	}
	if len(distinct)+len(writes) > maxHandoffBatchOperations || total > maxHandoffBatchBytes {
		return nil, ErrHandoffBatchLimit
	}
	// Decode the exact durable payloads first so every acknowledged result
	// is independent of the caller's request buffers.
	for _, i := range changed {
		key := s.recordKey(records[i].Authority.Entity)
		record, err := decodeRecord(authoritykv.Value{Key: key, Revision: records[i].Revision, Data: payloads[key]})
		if err != nil {
			return nil, err
		}
		records[i] = record
	}
	applied, revision, err := backend.TransactRevision(ctx, distinct, writes)
	if err != nil {
		return nil, err
	}
	if !applied {
		return nil, errHandoffBatchCompareFailed
	}
	if revision <= 0 {
		return nil, authoritykv.ErrResultUnknown
	}
	for _, i := range changed {
		records[i].Revision = revision
	}
	return records, nil
}
