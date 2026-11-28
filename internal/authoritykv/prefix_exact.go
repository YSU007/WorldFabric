package authoritykv

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

var (
	_ PrefixExactStore = (*Etcd)(nil)
	_ PrefixExactStore = (*Memory)(nil)
)

func validatePrefixExact(limit, exactKeys, budget int) error {
	if limit < 1 || limit > maxRangePageSize {
		return fmt.Errorf("%w: invalid mixed read prefix limit", ErrInvalid)
	}
	if exactKeys >= budget {
		return fmt.Errorf("%w: mixed read exceeds the operation limit", ErrInvalid)
	}
	return nil
}

func (e *Etcd) ListWithExact(ctx context.Context, prefix string, limit int, keys []string) ([]Value, []Value, int64, error) {
	if err := validatePrefixExact(limit, len(keys), e.FusedReadBudget()); err != nil {
		return nil, nil, 0, err
	}
	if err := validateReadKeys(keys); err != nil {
		return nil, nil, 0, err
	}
	start := []byte(prefix)
	if len(start) == 0 {
		start = []byte{0}
	}
	request := txnRequest{Success: make([]wireOperation, 1+len(keys))}
	// With no sort options etcd reads keys in byte order and need only
	// inspect one extra key to determine whether the prefix is complete.
	request.Success[0].Range = &rangeRequest{Key: start, End: prefixEnd(prefix), Limit: limit}
	for i, key := range keys {
		request.Success[i+1].Range = &rangeRequest{Key: []byte(key)}
	}
	var prefixRows, exactRows []Value
	var revision int64
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		prefixRows, exactRows, revision, err = decodePrefixExactRead(raw, prefix, limit, keys)
		return err
	})
	return prefixRows, exactRows, revision, err
}

func decodePrefixExactRead(raw []byte, prefix string, limit int, keys []string) ([]Value, []Value, int64, error) {
	var reply readTxnResponse
	if err := json.Unmarshal(raw, &reply); err != nil {
		return nil, nil, 0, err
	}
	revision := reply.Header.Revision
	if revision <= 0 || !reply.Succeeded || len(reply.Responses) != 1+len(keys) {
		return nil, nil, 0, fmt.Errorf("%w: invalid mixed read acknowledgement", ErrUnavailable)
	}
	// The transaction header provides the common snapshot revision.
	// Individual range responses need not repeat that header.
	page := reply.Responses[0].Range
	if page == nil || len(page.Values) > limit {
		return nil, nil, 0, fmt.Errorf("%w: invalid mixed read prefix operation", ErrUnavailable)
	}
	prefixRows, err := decodePrefixRows(page.Values, prefix, 0, revision)
	if err != nil {
		return nil, nil, 0, err
	}
	exactRows, err := decodeExactRows(reply.Responses[1:], keys, revision, 0)
	if err != nil {
		return nil, nil, 0, err
	}
	if page.More {
		return nil, nil, 0, ErrReadLimit
	}
	return prefixRows, exactRows, revision, nil
}

func decodePrefixRows(values []wireValue, prefix string, after, revision int64) ([]Value, error) {
	rows := make([]Value, 0, len(values))
	var previous string
	for _, row := range values {
		key := string(row.Key)
		if key <= previous || !strings.HasPrefix(key, prefix) || row.Revision <= after || row.Revision > revision {
			return nil, fmt.Errorf("%w: invalid mixed read prefix row", ErrUnavailable)
		}
		rows = append(rows, Value{Key: key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
		previous = key
	}
	return rows, nil
}

func (m *Memory) ListWithExact(ctx context.Context, prefix string, limit int, keys []string) ([]Value, []Value, int64, error) {
	if err := validatePrefixExact(limit, len(keys), MaxReadBatch); err != nil {
		return nil, nil, 0, err
	}
	if err := validateReadKeys(keys); err != nil {
		return nil, nil, 0, err
	}
	m.mu.RLock()
	if err := ctx.Err(); err != nil {
		m.mu.RUnlock()
		return nil, nil, 0, err
	}
	revision := m.revision
	var prefixRows []Value
	for key, value := range m.values {
		if strings.HasPrefix(key, prefix) {
			if len(prefixRows) == limit {
				m.mu.RUnlock()
				return nil, nil, 0, ErrReadLimit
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
	return prefixRows, exactRows, revision, nil
}
