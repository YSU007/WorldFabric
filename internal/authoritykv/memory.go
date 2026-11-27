package authoritykv

import (
	"bytes"
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"sync"
)

// Memory is a process-local implementation. Share the same instance among
// clients that must coordinate against the same domain.
type Memory struct {
	mu       sync.RWMutex
	values   map[string]Value
	revision int64
}

func NewMemory() *Memory {
	return &Memory{values: make(map[string]Value)}
}

var _ ValueRevisionStore = (*Memory)(nil)
var _ ChangedStore = (*Memory)(nil)

func (m *Memory) Get(ctx context.Context, key string) (Value, bool, error) {
	if err := validateKey(key); err != nil {
		return Value{}, false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return Value{}, false, err
	}
	value, ok := m.values[key]
	value.Data = bytes.Clone(value.Data)
	return value, ok, nil
}

func (m *Memory) List(ctx context.Context, prefix string) ([]Value, error) {
	values, _, err := m.ListRevision(ctx, prefix)
	return values, err
}

func (m *Memory) ListRevision(ctx context.Context, prefix string) ([]Value, int64, error) {
	m.mu.RLock()
	if err := ctx.Err(); err != nil {
		m.mu.RUnlock()
		return nil, 0, err
	}
	revision := m.revision
	var result []Value
	for key, value := range m.values {
		if strings.HasPrefix(key, prefix) {
			value.Data = bytes.Clone(value.Data)
			result = append(result, value)
		}
	}
	m.mu.RUnlock()
	slices.SortFunc(result, func(a, b Value) int { return cmp.Compare(a.Key, b.Key) })
	return result, revision, nil
}

func (m *Memory) GetMany(ctx context.Context, keys []string) ([]Value, error) {
	rows, _, err := m.getMany(ctx, keys, 0)
	return rows, err
}

func (m *Memory) GetManyAfter(ctx context.Context, keys []string, after int64) ([]Value, int64, error) {
	if after < 1 {
		return nil, 0, ErrInvalid
	}
	return m.getMany(ctx, keys, after)
}

func (m *Memory) getMany(ctx context.Context, keys []string, after int64) ([]Value, int64, error) {
	if err := validateReadBatch(keys); err != nil {
		return nil, 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if m.revision < after {
		return nil, 0, ErrUnavailable
	}
	result := make([]Value, 0, len(keys))
	for _, key := range keys {
		value, present := m.values[key]
		if !present && after > 0 {
			return nil, 0, ErrReadMissing
		}
		if present && value.Revision > after {
			value.Data = bytes.Clone(value.Data)
			result = append(result, value)
		}
	}
	return result, m.revision, nil
}

func (m *Memory) Transact(ctx context.Context, checks []Check, writes []Write) (bool, error) {
	ok, _, err := m.TransactRevision(ctx, checks, writes)
	return ok, err
}

func (m *Memory) TransactRevision(ctx context.Context, checks []Check, writes []Write) (bool, int64, error) {
	return m.TransactValueRevision(ctx, checks, nil, writes)
}

func (m *Memory) TransactValueRevision(ctx context.Context, checks []Check, values []ValueCheck, writes []Write) (bool, int64, error) {
	if err := validateValueChecks(values); err != nil {
		return false, 0, err
	}
	if err := validateTransaction(checks, writes); err != nil {
		return false, 0, err
	}
	for _, write := range writes {
		if write.LeaseID != 0 {
			return false, 0, ErrInvalid
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	for _, check := range checks {
		if m.values[check.Key].Revision != check.Revision {
			return false, 0, nil
		}
	}
	for _, check := range values {
		if !bytes.Equal(m.values[check.Key].Data, check.Data) {
			return false, 0, nil
		}
	}
	// An absent delete is a successful no-op and does not advance revisions.
	changes := false
	for _, write := range writes {
		if !write.Delete || m.values[write.Key].Revision != 0 {
			changes = true
			break
		}
	}
	if !changes {
		return true, m.revision, nil
	}
	if m.revision == math.MaxInt64 {
		return false, 0, ErrUnavailable
	}
	m.revision++
	if m.values == nil {
		m.values = make(map[string]Value)
	}
	for _, write := range writes {
		if write.Delete {
			delete(m.values, write.Key)
			continue
		}
		m.values[write.Key] = Value{Key: write.Key, Data: bytes.Clone(write.Data), Revision: m.revision}
	}
	return true, m.revision, nil
}
