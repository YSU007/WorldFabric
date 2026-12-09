package authoritykv

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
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

// SnapshotPage returns a bounded page and its selected snapshot revision.
// Values are ordered by key and independently owned by the caller.
type SnapshotPage struct {
	Values    []Value
	Revision  int64
	ClusterID uint64 // Zero if the backend cannot identify the cluster.
	More      bool
}

// SnapshotPager reads an ordered prefix page at a fixed revision. The first
// page can select a linearizable revision by passing zero.
type SnapshotPager interface {
	ReadSnapshotPage(ctx context.Context, prefix, after string, revision int64, limit int) (SnapshotPage, error)
}

// SnapshotWindowPager reads a bounded half-open interval at an already
// selected revision. Disjoint windows can be read independently.
type SnapshotWindowPager interface {
	ReadSnapshotWindow(context.Context, ReadWindow, int64) (SnapshotPage, error)
}

var (
	_ SnapshotPager       = (*Etcd)(nil)
	_ SnapshotWindowPager = (*Etcd)(nil)
)

func (e *Etcd) ReadPage(ctx context.Context, prefix, after string, limit int) ([]Value, bool, error) {
	page, err := e.ReadSnapshotPage(ctx, prefix, after, 0, limit)
	return page.Values, page.More, err
}

func (e *Etcd) ReadSnapshotPage(ctx context.Context, prefix, after string, revision int64, limit int) (SnapshotPage, error) {
	if err := validatePage(prefix, after, limit); err != nil {
		return SnapshotPage{}, err
	}
	if revision < 0 {
		return SnapshotPage{}, fmt.Errorf("%w: invalid snapshot revision", ErrInvalid)
	}
	start := []byte(prefix)
	if after != "" {
		start = append([]byte(after), 0)
	}
	// etcd's default order is ascending by key. Explicit sorting can force
	// older versions to load the whole remaining range before applying Limit.
	return e.readSnapshotPage(ctx, rangeRequest{Key: start, End: prefixEnd(prefix), Revision: revision, Limit: limit})
}

func (e *Etcd) ReadSnapshotWindow(ctx context.Context, window ReadWindow, revision int64) (SnapshotPage, error) {
	if window.Start == "" || window.Start >= window.End || window.Limit < 1 || window.Limit > maxRangePageSize || revision <= 0 {
		return SnapshotPage{}, ErrInvalid
	}
	return e.readSnapshotPage(ctx, rangeRequest{Key: []byte(window.Start), End: []byte(window.End), Revision: revision, Limit: window.Limit})
}

func (e *Etcd) readSnapshotPage(ctx context.Context, request rangeRequest) (SnapshotPage, error) {
	revision := request.Revision
	start, end := string(request.Key), string(request.End)
	for {
		page, err := e.readSnapshotRange(ctx, request)
		if errors.Is(err, errResponseLimit) && request.Limit > 1 {
			request.Limit /= 2
			continue
		}
		if err != nil {
			return SnapshotPage{}, err
		}
		if revision == 0 {
			revision = page.Header.Revision
		}
		if page.Header.Revision < revision || len(page.Values) > request.Limit || (page.More && len(page.Values) == 0) {
			return SnapshotPage{}, fmt.Errorf("%w: invalid etcd cursor page", ErrUnavailable)
		}
		result := make([]Value, 0, len(page.Values))
		var previous string
		for _, value := range page.Values {
			key := string(value.Key)
			if key < start || end != "\x00" && key >= end || key <= previous || value.Revision > revision {
				return SnapshotPage{}, fmt.Errorf("%w: invalid etcd prefix response", ErrUnavailable)
			}
			result = append(result, Value{Key: key, Data: value.Data, Revision: value.Revision, LeaseID: value.LeaseID})
			previous = key
		}
		clusterID, _ := strconv.ParseUint(page.Header.ClusterID.String(), 10, 64)
		return SnapshotPage{Values: result, Revision: revision, ClusterID: clusterID, More: page.More}, nil
	}
}
