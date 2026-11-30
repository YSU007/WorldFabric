package authoritykv

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

var (
	_ PrefixChangesStore = (*Etcd)(nil)
	_ PrefixChangesStore = (*Memory)(nil)
)

func validatePrefixChanges(prefix string, after int64, limit int, keys []string) error {
	if prefix == "" || after <= 0 || after == math.MaxInt64 || len(keys) > MaxReadBatch-2 {
		return fmt.Errorf("%w: invalid live prefix change request", ErrInvalid)
	}
	return validatePrefixExact(limit, keys)
}

func (e *Etcd) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (PrefixChangesSnapshot, error) {
	if err := validatePrefixChanges(prefix, after, limit, keys); err != nil {
		return PrefixChangesSnapshot{}, err
	}
	request := txnRequest{Success: make([]wireOperation, 2+len(keys))}
	copy(request.Success, prefixChangesOperations(prefix, after, limit))
	for i, key := range keys {
		request.Success[i+2].Range = &rangeRequest{Key: []byte(key)}
	}
	var snapshot PrefixChangesSnapshot
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		snapshot, err = decodePrefixChanges(raw, prefix, after, limit, keys)
		return err
	})
	if err != nil && !errors.Is(err, ErrReadLimit) {
		return PrefixChangesSnapshot{}, err
	}
	return snapshot, err
}

func prefixChangesOperations(prefix string, after int64, limit int) []wireOperation {
	start, end := []byte(prefix), prefixEnd(prefix)
	// Count the full prefix independently of etcd's revision-filtered Range.
	return []wireOperation{
		{Range: &rangeRequest{Key: start, End: end, CountOnly: true}},
		{Range: &rangeRequest{Key: start, End: end, Limit: limit, MinModRevision: after + 1}},
	}
}

// ListPrefixChangesWithRevisionHints reads prefix deltas and identified exact
// revision hints within one linearizable, read-only transaction. On a known
// hint comparison failure both the delta and complete requested values come
// from the unfiltered branch of that same transaction.
func (e *Etcd) ListPrefixChangesWithRevisionHints(ctx context.Context, prefix string, after int64, limit int,
	hints []ExactRevisionHint,
) (PrefixChangesSnapshot, RevisionExactSnapshot, error) {
	keys, hinted, err := revisionHintKeys(hints)
	if err != nil {
		return PrefixChangesSnapshot{}, RevisionExactSnapshot{}, err
	}
	if err := validatePrefixChanges(prefix, after, limit, keys); err != nil {
		return PrefixChangesSnapshot{}, RevisionExactSnapshot{}, err
	}
	if !hinted {
		delta, err := e.ListPrefixChanges(ctx, prefix, after, limit, keys)
		if err == nil && delta.ClusterID == 0 {
			return PrefixChangesSnapshot{}, RevisionExactSnapshot{}, fmt.Errorf("%w: hinted prefix read lacks a valid cluster identity", ErrUnavailable)
		}
		exact := RevisionExactSnapshot{Rows: delta.Exact, Revision: delta.Revision, ClusterID: delta.ClusterID}
		delta.Exact = nil
		return delta, exact, err
	}
	request := appendRevisionHintOps(txnRequest{
		Success: prefixChangesOperations(prefix, after, limit),
		Failure: prefixChangesOperations(prefix, after, limit),
	}, hints)
	var delta PrefixChangesSnapshot
	var exact RevisionExactSnapshot
	err = e.readTxn(ctx, request, func(raw []byte) error {
		var reply revisionExactReply
		if err := json.Unmarshal(raw, &reply); err != nil {
			return err
		}
		revision := reply.Header.Revision
		if revision < after || len(reply.Responses) != 2+len(hints) {
			return fmt.Errorf("%w: invalid hinted prefix acknowledgement", ErrUnavailable)
		}
		clusterID, err := reply.Header.clusterIdentity()
		if err != nil || clusterID == 0 {
			return fmt.Errorf("%w: hinted prefix read lacks a valid cluster identity", ErrUnavailable)
		}
		if err := validateRevisionHintOperations(reply.Responses, revision); err != nil {
			return err
		}
		delta, err = decodePrefixChangeRanges(reply.Responses[0].Range, reply.Responses[1].Range,
			prefix, after, limit, revision, clusterID)
		if err != nil && !errors.Is(err, ErrReadLimit) {
			return err
		}
		values, exactErr := decodeRevisionHintRows(RevisionExactSnapshot{Revision: revision, ClusterID: clusterID,
			UsedHints: reply.Succeeded}, reply.Responses[2:], hints)
		if exactErr != nil {
			return exactErr
		}
		if err == nil {
			exact = values
		}
		return err
	})
	if err != nil && !errors.Is(err, ErrReadLimit) {
		return PrefixChangesSnapshot{}, RevisionExactSnapshot{}, err
	}
	return delta, exact, err
}

func decodePrefixChanges(raw []byte, prefix string, after int64, limit int, keys []string) (PrefixChangesSnapshot, error) {
	var reply readTxnResponse
	if err := json.Unmarshal(raw, &reply); err != nil {
		return PrefixChangesSnapshot{}, err
	}
	revision := reply.Header.Revision
	if revision < after || !reply.Succeeded || len(reply.Responses) != 2+len(keys) {
		return PrefixChangesSnapshot{}, fmt.Errorf("%w: invalid prefix changes acknowledgement", ErrUnavailable)
	}
	clusterID, err := reply.Header.clusterIdentity()
	if err != nil {
		return PrefixChangesSnapshot{}, err
	}
	snapshot, rangeErr := decodePrefixChangeRanges(reply.Responses[0].Range, reply.Responses[1].Range,
		prefix, after, limit, revision, clusterID)
	if rangeErr != nil && !errors.Is(rangeErr, ErrReadLimit) {
		return snapshot, rangeErr
	}
	exact, err := decodeExactRows(reply.Responses[2:], keys, revision, 0)
	if err != nil {
		return PrefixChangesSnapshot{}, err
	}
	if rangeErr == nil {
		snapshot.Exact = exact
	}
	return snapshot, rangeErr
}

func decodePrefixChangeRanges(count, changes *rangeResponse, prefix string, after int64, limit int, revision int64,
	clusterID uint64,
) (PrefixChangesSnapshot, error) {
	if count == nil || count.More || len(count.Values) != 0 || changes == nil || len(changes.Values) > limit ||
		count.Count < int64(len(changes.Values)) || (changes.More && (len(changes.Values) != limit || count.Count <= int64(len(changes.Values)))) {
		return PrefixChangesSnapshot{}, fmt.Errorf("%w: invalid prefix changes ranges", ErrUnavailable)
	}
	rows, err := decodePrefixRows(changes.Values, prefix, after, revision)
	if err != nil {
		return PrefixChangesSnapshot{}, err
	}
	if changes.More {
		return PrefixChangesSnapshot{Revision: revision, ClusterID: clusterID}, ErrReadLimit
	}
	return PrefixChangesSnapshot{Revision: revision, ClusterID: clusterID, Total: count.Count, Changes: rows}, nil
}

func (m *Memory) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (PrefixChangesSnapshot, error) {
	if err := validatePrefixChanges(prefix, after, limit, keys); err != nil {
		return PrefixChangesSnapshot{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return PrefixChangesSnapshot{}, err
	}
	if m.revision < after {
		return PrefixChangesSnapshot{}, fmt.Errorf("%w: prefix revision regressed", ErrUnavailable)
	}
	snapshot := PrefixChangesSnapshot{Revision: m.revision}
	for key, value := range m.values {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		snapshot.Total++
		if value.Revision <= after {
			continue
		}
		if len(snapshot.Changes) == limit {
			return PrefixChangesSnapshot{Revision: m.revision}, ErrReadLimit
		}
		value.Data = bytes.Clone(value.Data)
		snapshot.Changes = append(snapshot.Changes, value)
	}
	for _, key := range keys {
		if value, found := m.values[key]; found {
			value.Data = bytes.Clone(value.Data)
			snapshot.Exact = append(snapshot.Exact, value)
		}
	}
	slices.SortFunc(snapshot.Changes, func(a, b Value) int { return cmp.Compare(a.Key, b.Key) })
	if err := ctx.Err(); err != nil {
		return PrefixChangesSnapshot{}, err
	}
	return snapshot, nil
}
