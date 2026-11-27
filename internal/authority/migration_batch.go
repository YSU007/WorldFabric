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

var errHandoffCompareFailed = errors.New("handoff batch comparison failed")

// A nil records slice omits result reconstruction for operations whose
// callers need only the transaction outcome. Their planned writes must already
// be validated before reaching this helper.
func (s *Store) writeHandoffBatch(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write, records []Record, changed []int) ([]Record, error) {
	result, err := s.writeHandoffBatchWithValues(ctx, checks, nil, writes, records, changed)
	if err == errHandoffCompareFailed {
		err = ErrConflict
	}
	return result, err
}

func (s *Store) writeHandoffBatchWithValues(ctx context.Context, checks []authoritykv.Check, values []authoritykv.ValueCheck,
	writes []authoritykv.Write, records []Record, changed []int,
) ([]Record, error) {
	if len(changed) == 0 {
		return records, nil
	}
	backend, ok := s.kv.(authoritykv.RevisionStore)
	if !ok {
		return nil, ErrHandoffBatchLimit
	}
	transact := backend.TransactRevision
	if len(values) != 0 {
		if valueBackend, ok := backend.(authoritykv.ValueRevisionStore); ok {
			transact = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
				return valueBackend.TransactValueRevision(ctx, checks, values, writes)
			}
		} else {
			return nil, ErrHandoffBatchLimit
		}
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
	var payloads map[string][]byte
	if records != nil {
		payloads = make(map[string][]byte, len(writes))
	}
	for _, write := range writes {
		total += len(write.Key) + len(write.Data)
		if payloads != nil {
			payloads[write.Key] = write.Data
		}
	}
	for _, check := range values {
		total += len(check.Key) + len(check.Data)
	}
	if len(distinct)+len(values)+len(writes) > maxHandoffBatchOperations || total > maxHandoffBatchBytes {
		return nil, ErrHandoffBatchLimit
	}
	// Decode the exact durable payloads first so every acknowledged result
	// is independent of the caller's request buffers.
	if records != nil {
		for _, i := range changed {
			key := s.recordKey(records[i].Authority.Entity)
			record, err := decodeRecord(authoritykv.Value{Key: key, Revision: records[i].Revision, Data: payloads[key]})
			if err != nil {
				return nil, err
			}
			records[i] = record
		}
	}
	applied, revision, err := transact(ctx, distinct, writes)
	if err != nil {
		return nil, err
	}
	if !applied {
		return nil, errHandoffCompareFailed
	}
	if revision <= 0 {
		return nil, authoritykv.ErrResultUnknown
	}
	if records != nil {
		for _, i := range changed {
			records[i].Revision = revision
		}
	}
	return records, nil
}
