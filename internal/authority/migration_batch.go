package authority

import (
	"context"
	"errors"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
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
func (s *Store) writeHandoffBatch(ctx context.Context, actor mesh.Identity, stage Stage, checks []authoritykv.Check,
	writes []authoritykv.Write, records, eventRecords []Record, changed []int, mutations []runtimeevents.Event,
) ([]Record, error) {
	result, err := s.writeHandoffBatchWithValues(ctx, actor, stage, checks, nil, writes, records, eventRecords, changed, mutations)
	if err == errHandoffCompareFailed {
		err = ErrConflict
	}
	return result, err
}

func (s *Store) writeHandoffBatchWithValues(ctx context.Context, actor mesh.Identity, stage Stage, checks []authoritykv.Check, values []authoritykv.ValueCheck,
	writes []authoritykv.Write, records, eventRecords []Record, changed []int, mutations []runtimeevents.Event,
) ([]Record, error) {
	if len(changed) == 0 {
		return records, nil
	}
	if _, ok := s.kv.(authoritykv.RevisionStore); !ok {
		return nil, ErrHandoffBatchLimit
	}
	if _, ok := s.kv.(authoritykv.ValueRevisionStore); len(values) != 0 && !ok {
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
	applied, revision, err := s.transactRevision(ctx, distinct, values, writes)
	s.noteLifecycleResult(err)
	if err != nil {
		return nil, err
	}
	if !applied {
		return nil, errHandoffCompareFailed
	}
	if revision <= 0 {
		s.noteLifecycleResult(authoritykv.ErrResultUnknown)
		return nil, authoritykv.ErrResultUnknown
	}
	s.recordHandoffOutcome(stage, uint64(len(changed)))
	if records != nil {
		for _, i := range changed {
			records[i].Revision = revision
		}
	}
	if events := s.lifecycle.Load(); events != nil {
		if records != nil {
			eventRecords = records
		}
		if eventRecords != nil {
			for _, i := range changed {
				publishHandoff(ctx, events, actor, eventRecords[i], revision)
			}
		}
		for _, event := range mutations {
			publishLifecycleRecord(ctx, events, event, revision)
		}
	}
	return records, nil
}
