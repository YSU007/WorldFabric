package authoritykv

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// PrefixChangesStore reads one linearizable snapshot of a prefix. It returns
// extant rows modified strictly after the supplied revision, ordered by key.
// Total counts all extant prefix rows before filtering. Complete means no
// matching row was truncated by the limit. Deleted keys do not appear.
// An empty prefix selects all keys.
type PrefixChangesStore interface {
	ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int) (changes []Value, revision int64, total int64, complete bool, err error)
}

var _ PrefixChangesStore = (*Etcd)(nil)
var _ PrefixChangesStore = (*Memory)(nil)

func (e *Etcd) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int) ([]Value, int64, int64, bool, error) {
	if err := validatePrefixChanges(after, limit); err != nil {
		return nil, 0, 0, false, err
	}
	start := []byte(prefix)
	if len(start) == 0 {
		start = []byte{0}
	}
	// A normal etcd Range is linearizable and ordered by key. Its minimum
	// modification revision is inclusive, while our cursor excludes after.
	page, err := e.readRange(ctx, rangeRequest{
		Key: start, End: prefixEnd(prefix), Limit: limit, MinModRevision: after + 1,
	})
	if err != nil {
		if errors.Is(err, errResponseLimit) {
			err = errors.Join(ErrReadLimit, err)
		}
		return nil, 0, 0, false, err
	}
	revision := page.Header.Revision
	size := len(page.Values)
	// etcd returns the unfiltered key count even when the changed subset is
	// empty. Its JSON gateway omits the count field for a zero count.
	if revision < after || size > limit || page.Count < int64(size) ||
		(page.More && (size != limit || page.Count == int64(size))) ||
		(after == 0 && !page.More && page.Count != int64(size)) {
		return nil, 0, 0, false, fmt.Errorf("%w: invalid etcd prefix changes response", ErrUnavailable)
	}
	changes := make([]Value, 0, size)
	previous := ""
	for _, row := range page.Values {
		key := string(row.Key)
		if key <= previous || !strings.HasPrefix(key, prefix) || row.Revision <= after || row.Revision > revision {
			return nil, 0, 0, false, fmt.Errorf("%w: invalid etcd prefix changes row", ErrUnavailable)
		}
		changes = append(changes, Value{Key: key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
		previous = key
	}
	return changes, revision, page.Count, !page.More, nil
}

func (m *Memory) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int) ([]Value, int64, int64, bool, error) {
	if err := validatePrefixChanges(after, limit); err != nil {
		return nil, 0, 0, false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, false, err
	}
	if m.revision < after {
		return nil, 0, 0, false, ErrUnavailable
	}
	changes := make([]Value, 0, min(limit, len(m.values)))
	var total int64
	complete := true
	for key, row := range m.values {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		total++
		if row.Revision <= after {
			continue
		}
		// Keep the lowest keys without retaining all modified rows.
		i, _ := slices.BinarySearchFunc(changes, key, func(value Value, key string) int {
			return cmp.Compare(value.Key, key)
		})
		if len(changes) < limit {
			changes = slices.Insert(changes, i, row)
			continue
		}
		complete = false
		if i < limit {
			copy(changes[i+1:], changes[i:limit-1])
			changes[i] = row
		}
	}
	for i := range changes {
		changes[i].Data = bytes.Clone(changes[i].Data)
	}
	return changes, m.revision, total, complete, nil
}

func validatePrefixChanges(after int64, limit int) error {
	if after < 0 || after == math.MaxInt64 || limit < 1 || limit > maxRangePageSize {
		return fmt.Errorf("%w: invalid prefix changes cursor or limit", ErrInvalid)
	}
	return nil
}
