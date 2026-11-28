package authoritykv

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
)

// ReadWindow selects a bounded half-open interval in bytewise key order.
type ReadWindow struct {
	Start, End string
	Limit      int
}

type WindowSnapshot struct {
	Rows     [2][]Value
	More     [2]bool
	Exact    []Value
	Revision int64
}

// WindowStore reads two ordered bounded intervals and exact keys under one
// linearizable revision. Present exact rows follow the requested key order.
type WindowStore interface {
	ScopedStore
	ReadWindows(context.Context, [2]ReadWindow, []string) (WindowSnapshot, error)
}

var (
	_ WindowStore = (*Etcd)(nil)
	_ WindowStore = (*Memory)(nil)
)

func validateWindows(windows [2]ReadWindow, keys []string) error {
	for _, window := range windows {
		if window.Start == "" || window.Start >= window.End || window.Limit < 1 || window.Limit > maxRangePageSize {
			return ErrInvalid
		}
	}
	if len(keys)+len(windows) > MaxReadBatch {
		return ErrInvalid
	}
	if len(keys) != 0 {
		return validateReadBatch(keys)
	}
	return nil
}

func (e *Etcd) ReadWindows(ctx context.Context, windows [2]ReadWindow, keys []string) (WindowSnapshot, error) {
	if err := validateWindows(windows, keys); err != nil {
		return WindowSnapshot{}, err
	}
	request := txnRequest{Success: make([]wireOperation, len(windows)+len(keys))}
	for i, window := range windows {
		request.Success[i].Range = &rangeRequest{Key: []byte(window.Start), End: []byte(window.End), Limit: window.Limit}
	}
	for i, key := range keys {
		request.Success[len(windows)+i].Range = &rangeRequest{Key: []byte(key)}
	}
	var result WindowSnapshot
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		result, err = decodeWindows(raw, windows, keys)
		return err
	})
	if err != nil {
		return WindowSnapshot{}, err
	}
	return result, nil
}

func decodeWindows(raw []byte, windows [2]ReadWindow, keys []string) (WindowSnapshot, error) {
	var reply readTxnResponse
	if err := json.Unmarshal(raw, &reply); err != nil {
		return WindowSnapshot{}, err
	}
	revision := reply.Header.Revision
	if revision <= 0 || !reply.Succeeded || len(reply.Responses) != len(windows)+len(keys) {
		return WindowSnapshot{}, fmt.Errorf("%w: invalid window acknowledgement", ErrUnavailable)
	}
	result := WindowSnapshot{Revision: revision}
	for i, window := range windows {
		page := reply.Responses[i].Range
		if page == nil || len(page.Values) > window.Limit || (page.More && len(page.Values) != window.Limit) {
			return WindowSnapshot{}, fmt.Errorf("%w: invalid window bounds", ErrUnavailable)
		}
		var previous string
		for _, row := range page.Values {
			key := string(row.Key)
			if key < window.Start || key >= window.End || key <= previous || row.Revision < 1 || row.Revision > revision {
				return WindowSnapshot{}, fmt.Errorf("%w: invalid window row", ErrUnavailable)
			}
			result.Rows[i] = append(result.Rows[i], Value{Key: key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
			previous = key
		}
		result.More[i] = page.More
	}
	var err error
	result.Exact, err = decodeExactRows(reply.Responses[len(windows):], keys, revision, 0)
	if err != nil {
		return WindowSnapshot{}, err
	}
	return result, nil
}

func (m *Memory) ReadWindows(ctx context.Context, windows [2]ReadWindow, keys []string) (WindowSnapshot, error) {
	if err := validateWindows(windows, keys); err != nil {
		return WindowSnapshot{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return WindowSnapshot{}, err
	}
	result := WindowSnapshot{Revision: m.revision}
	for i, window := range windows {
		for key, value := range m.values {
			if key >= window.Start && key < window.End {
				result.Rows[i] = append(result.Rows[i], value)
			}
		}
		slices.SortFunc(result.Rows[i], func(a, b Value) int { return cmp.Compare(a.Key, b.Key) })
		if len(result.Rows[i]) > window.Limit {
			result.More[i] = true
			result.Rows[i] = result.Rows[i][:window.Limit]
		}
		for j := range result.Rows[i] {
			result.Rows[i][j].Data = bytes.Clone(result.Rows[i][j].Data)
		}
	}
	for _, key := range keys {
		if value, found := m.values[key]; found {
			value.Data = bytes.Clone(value.Data)
			result.Exact = append(result.Exact, value)
		}
	}
	return result, nil
}
