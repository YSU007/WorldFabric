package authoritykv

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// CursorStore reads one bounded, ordered prefix page at the current revision.
// The cursor is the last key from the preceding page and is excluded.
type CursorStore interface {
	Store
	ReadPage(ctx context.Context, prefix, after string, limit int) ([]Value, bool, error)
}

// ReadPage uses a bounded backend read when available. Compact in-process
// implementations can use their existing consistent prefix snapshot.
func ReadPage(ctx context.Context, store Store, prefix, after string, limit int) ([]Value, bool, error) {
	if err := validatePage(prefix, after, limit); err != nil {
		return nil, false, err
	}
	if paged, ok := store.(CursorStore); ok {
		return paged.ReadPage(ctx, prefix, after, limit)
	}
	values, err := store.List(ctx, prefix)
	if err != nil {
		return nil, false, err
	}
	start := sort.Search(len(values), func(i int) bool { return values[i].Key > after })
	values = values[start:]
	if len(values) > limit {
		return values[:limit], true, nil
	}
	return values, false, nil
}

func validatePage(prefix, after string, limit int) error {
	if prefix == "" || (after != "" && !strings.HasPrefix(after, prefix)) || limit < 1 || limit > maxRangePageSize {
		return fmt.Errorf("%w: invalid prefix cursor", ErrInvalid)
	}
	return nil
}

func (e *Etcd) ReadPage(ctx context.Context, prefix, after string, limit int) ([]Value, bool, error) {
	if err := validatePage(prefix, after, limit); err != nil {
		return nil, false, err
	}
	start := []byte(prefix)
	if after != "" {
		start = append([]byte(after), 0)
	}
	request := rangeRequest{Key: start, End: prefixEnd(prefix), Limit: limit, Order: "ASCEND"}
	for {
		page, err := e.readRange(ctx, request)
		if errors.Is(err, errResponseLimit) && request.Limit > 1 {
			request.Limit /= 2
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if len(page.Values) > request.Limit || (page.More && len(page.Values) == 0) {
			return nil, false, fmt.Errorf("%w: invalid etcd cursor page", ErrUnavailable)
		}
		result := make([]Value, 0, len(page.Values))
		previous := after
		for _, value := range page.Values {
			key := string(value.Key)
			if key <= previous || !strings.HasPrefix(key, prefix) {
				return nil, false, fmt.Errorf("%w: invalid etcd prefix response", ErrUnavailable)
			}
			result = append(result, Value{Key: key, Data: value.Data, Revision: value.Revision, LeaseID: value.LeaseID})
			previous = key
		}
		return result, page.More, nil
	}
}
