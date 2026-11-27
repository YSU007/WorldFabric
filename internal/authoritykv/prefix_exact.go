package authoritykv

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
)

var (
	_ PrefixChangesExactStore = (*Etcd)(nil)
	_ PrefixChangesExactStore = (*Memory)(nil)
)

func validatePrefixExact(limit int, keys []string) error {
	if limit < 1 || limit > maxRangePageSize {
		return fmt.Errorf("%w: invalid mixed read prefix limit", ErrInvalid)
	}
	if len(keys) >= MaxReadBatch {
		return fmt.Errorf("%w: mixed read exceeds the operation limit", ErrInvalid)
	}
	if len(keys) == 0 {
		return nil
	}
	return validateReadBatch(keys)
}

func (e *Etcd) ListWithExact(ctx context.Context, prefix string, limit int, keys []string) ([]Value, []Value, int64, error) {
	markers, exact, revision, _, err := e.listWithExact(ctx, prefix, 0, limit, keys)
	return markers, exact, revision, err
}

func (e *Etcd) ListChangesWithExact(ctx context.Context, prefix string, after int64, limit int, keys []string) ([]Value, []Value, int64, int64, error) {
	if err := validateChangesRevision(after); err != nil {
		return nil, nil, 0, 0, err
	}
	return e.listWithExact(ctx, prefix, after, limit, keys)
}

func validateChangesRevision(after int64) error {
	if after <= 0 || after == math.MaxInt64 {
		return fmt.Errorf("%w: invalid mixed read change revision", ErrInvalid)
	}
	return nil
}

func (e *Etcd) listWithExact(ctx context.Context, prefix string, after int64, limit int, keys []string) ([]Value, []Value, int64, int64, error) {
	if err := validatePrefixExact(limit, keys); err != nil {
		return nil, nil, 0, 0, err
	}
	start := []byte(prefix)
	if len(start) == 0 {
		start = []byte{0}
	}
	request := txnRequest{Success: make([]wireOperation, 1+len(keys))}
	// With no sort options etcd reads keys in byte order and need only
	// inspect one extra key to determine whether the prefix is complete.
	request.Success[0].Range = &rangeRequest{Key: start, End: prefixEnd(prefix), Limit: limit}
	if after > 0 {
		request.Success[0].Range.MinModRevision = after + 1 // The etcd filter is inclusive.
	}
	for i, key := range keys {
		request.Success[i+1].Range = &rangeRequest{Key: []byte(key)}
	}
	var prefixRows, exactRows []Value
	var revision, total int64
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		prefixRows, exactRows, revision, total, err = decodePrefixExactRead(raw, prefix, after, limit, keys)
		return err
	})
	return prefixRows, exactRows, revision, total, err
}

func decodePrefixExactRead(raw []byte, prefix string, after int64, limit int, keys []string) ([]Value, []Value, int64, int64, error) {
	var reply readTxnResponse
	if err := json.Unmarshal(raw, &reply); err != nil {
		return nil, nil, 0, 0, err
	}
	revision := reply.Header.Revision
	if revision <= 0 || revision < after || !reply.Succeeded || len(reply.Responses) != 1+len(keys) {
		return nil, nil, 0, 0, fmt.Errorf("%w: invalid mixed read acknowledgement", ErrUnavailable)
	}
	// The transaction header provides the common snapshot revision.
	// Individual range responses need not repeat that header.
	page := reply.Responses[0].Range
	if page == nil || len(page.Values) > limit {
		return nil, nil, 0, 0, fmt.Errorf("%w: invalid mixed read prefix operation", ErrUnavailable)
	}
	if after > 0 && (page.Count < int64(len(page.Values)) ||
		(page.More && (len(page.Values) != limit || page.Count == int64(len(page.Values))))) {
		return nil, nil, 0, 0, fmt.Errorf("%w: invalid mixed read prefix count", ErrUnavailable)
	}
	prefixRows := make([]Value, 0, len(page.Values))
	var previous string
	for _, row := range page.Values {
		key := string(row.Key)
		if key <= previous || !strings.HasPrefix(key, prefix) || row.Revision <= after || row.Revision > revision {
			return nil, nil, 0, 0, fmt.Errorf("%w: invalid mixed read prefix row", ErrUnavailable)
		}
		prefixRows = append(prefixRows, Value{Key: key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
		previous = key
	}
	exactRows, err := decodeExactRows(reply.Responses[1:], keys, revision, 0)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	if page.More {
		return nil, nil, 0, 0, ErrReadLimit
	}
	return prefixRows, exactRows, revision, page.Count, nil
}

func (m *Memory) ListWithExact(ctx context.Context, prefix string, limit int, keys []string) ([]Value, []Value, int64, error) {
	markers, exact, revision, _, err := m.listWithExact(ctx, prefix, 0, limit, keys)
	return markers, exact, revision, err
}

func (m *Memory) ListChangesWithExact(ctx context.Context, prefix string, after int64, limit int, keys []string) ([]Value, []Value, int64, int64, error) {
	if err := validateChangesRevision(after); err != nil {
		return nil, nil, 0, 0, err
	}
	return m.listWithExact(ctx, prefix, after, limit, keys)
}

func (m *Memory) listWithExact(ctx context.Context, prefix string, after int64, limit int, keys []string) ([]Value, []Value, int64, int64, error) {
	if err := validatePrefixExact(limit, keys); err != nil {
		return nil, nil, 0, 0, err
	}
	m.mu.RLock()
	if err := ctx.Err(); err != nil {
		m.mu.RUnlock()
		return nil, nil, 0, 0, err
	}
	revision := m.revision
	if revision < after {
		m.mu.RUnlock()
		return nil, nil, 0, 0, ErrUnavailable
	}
	var total int64
	var prefixRows []Value
	for key, value := range m.values {
		if strings.HasPrefix(key, prefix) {
			total++
			if value.Revision <= after {
				continue
			}
			if len(prefixRows) == limit {
				m.mu.RUnlock()
				return nil, nil, 0, 0, ErrReadLimit
			}
			value.Data = bytes.Clone(value.Data)
			prefixRows = append(prefixRows, value)
		}
	}
	exactRows := make([]Value, 0, len(keys))
	for _, key := range keys {
		if value, found := m.values[key]; found {
			value.Data = bytes.Clone(value.Data)
			exactRows = append(exactRows, value)
		}
	}
	m.mu.RUnlock()
	slices.SortFunc(prefixRows, func(a, b Value) int { return cmp.Compare(a.Key, b.Key) })
	return prefixRows, exactRows, revision, total, nil
}
