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
	start, end := []byte(prefix), prefixEnd(prefix)
	// Do not depend on whether etcd counts a revision-filtered Range before
	// or after the filter. Count the full prefix in a separate operation.
	request.Success[0].Range = &rangeRequest{Key: start, End: end, CountOnly: true}
	request.Success[1].Range = &rangeRequest{Key: start, End: end, Limit: limit, MinModRevision: after + 1}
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
	count, changes := reply.Responses[0].Range, reply.Responses[1].Range
	if count == nil || count.More || len(count.Values) != 0 || changes == nil || len(changes.Values) > limit ||
		count.Count < int64(len(changes.Values)) || (changes.More && (len(changes.Values) != limit || count.Count <= int64(len(changes.Values)))) {
		return PrefixChangesSnapshot{}, fmt.Errorf("%w: invalid prefix changes ranges", ErrUnavailable)
	}
	rows, err := decodePrefixRows(changes.Values, prefix, after, revision)
	if err != nil {
		return PrefixChangesSnapshot{}, err
	}
	exact, err := decodeExactRows(reply.Responses[2:], keys, revision, 0)
	if err != nil {
		return PrefixChangesSnapshot{}, err
	}
	if changes.More {
		return PrefixChangesSnapshot{Revision: revision, ClusterID: clusterID}, ErrReadLimit
	}
	return PrefixChangesSnapshot{Revision: revision, ClusterID: clusterID, Total: count.Count, Changes: rows, Exact: exact}, nil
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
