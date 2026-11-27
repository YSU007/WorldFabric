// Package authoritykv defines the linearizable authority storage contract.
package authoritykv

import (
	"context"
	"errors"
	"fmt"
	"math"
)

var (
	ErrInvalid  = errors.New("invalid authority store input")
	ErrRejected = errors.New("authority store rejected request")
	// ErrTransactionLimit means the backend rejected an entire transaction
	// before any write because its operation count or request size was too large.
	ErrTransactionLimit = fmt.Errorf("%w: transaction limit exceeded", ErrRejected)
	ErrUnavailable      = errors.New("authority store unavailable")
	ErrResultUnknown    = errors.New("authority transaction result unknown")
	ErrReadLimit        = errors.New("authority read exceeds backend response size")
	ErrReadMissing      = errors.New("authority changed read requires all requested keys")
	// ErrSnapshotCompacted means the pinned historical read must select a new snapshot.
	ErrSnapshotCompacted = fmt.Errorf("%w: snapshot revision was compacted", ErrRejected)
)

type Value struct {
	Key      string
	Data     []byte
	Revision int64
	LeaseID  int64
}

type Check struct {
	Key      string
	Revision int64 // Zero requires an absent key.
}

type Write struct {
	Key     string
	Data    []byte
	Delete  bool
	LeaseID int64 // Zero stores a permanent key. Supported by the etcd backend.
}

// Store operates on arbitrary binary keys represented by nonempty strings.
// Get and List return independent byte slices. List returns a consistent
// snapshot in bytewise key order, and an empty prefix selects all keys.
//
// Transact atomically applies all writes when all checks match. It returns
// (false, nil) for a known comparison failure. ErrResultUnknown requires a
// linearizable read or durable operation record to determine the outcome.
type Store interface {
	Get(context.Context, string) (Value, bool, error)
	List(context.Context, string) ([]Value, error)
	Transact(context.Context, []Check, []Write) (bool, error)
}

// RevisionStore reports the write revision from the successful atomic
// acknowledgement. Every key written by that transaction has this revision.
// A failed comparison or an error returns zero.
type RevisionStore interface {
	Store
	TransactRevision(context.Context, []Check, []Write) (bool, int64, error)
}

// ScopedStore exposes the committed revision of a prefix snapshot and reads
// multiple exact keys in a single linearizable snapshot. Missing exact keys
// are omitted. Present keys are returned in the requested order.
type ScopedStore interface {
	Store
	ListRevision(context.Context, string) ([]Value, int64, error)
	GetMany(context.Context, []string) ([]Value, error)
}

// PagedStore lets readers of compact prefixes request larger pages without
// changing the store's default for payload-bearing prefixes. The entire read
// still reflects one committed revision.
type PagedStore interface {
	ScopedStore
	ListRevisionWithPageSize(context.Context, string, int) ([]Value, int64, error)
}

// ChangedStore reads keys whose modification revision exceeds after. Success
// proves that every requested key exists in one linearizable snapshot at the
// returned revision. A missing key invalidates the entire read.
type ChangedStore interface {
	ScopedStore
	GetManyAfter(ctx context.Context, keys []string, after int64) ([]Value, int64, error)
}

// FilteredStore reads optional keys and changed values in one linearizable
// snapshot. The keys in after must exist. Their values are returned only when
// their modification revision exceeds the respective positive revision. A
// missing filtered key invalidates the read. All other keys are read in full
// when present. Present values are returned in the order of keys.
type FilteredStore interface {
	ScopedStore
	GetManyFiltered(ctx context.Context, keys []string, after map[string]int64) ([]Value, int64, error)
}

// exactReadFilter shares the exact-read transport while retaining the older
// uniform filter's inclusive wire comparison.
type exactReadFilter struct {
	uniform int64
	after   map[string]int64
}

func (f exactReadFilter) validate(keys []string) (int64, error) {
	if err := validateReadBatch(keys); err != nil {
		return 0, err
	}
	floor := f.uniform
	if len(f.after) == 0 {
		return floor, nil
	}
	matched := 0
	for _, key := range keys {
		if revision, found := f.after[key]; found {
			if revision < 1 || revision == math.MaxInt64 {
				return 0, fmt.Errorf("%w: invalid exact read revision", ErrInvalid)
			}
			floor = max(floor, revision)
			matched++
		}
	}
	if matched != len(f.after) {
		return 0, fmt.Errorf("%w: filter requires requested keys", ErrInvalid)
	}
	return floor, nil
}

func (f exactReadFilter) revisions(key string) (after, minimum int64) {
	if after = f.after[key]; after != 0 {
		return after, after + 1
	}
	return f.uniform, f.uniform
}

// MaxReadBatch bounds read-only transactions below the default etcd operation limit.
const MaxReadBatch = 96

func validateReadBatch(keys []string) error {
	if len(keys) == 0 || len(keys) > MaxReadBatch {
		return fmt.Errorf("%w: invalid exact read batch size", ErrInvalid)
	}
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if err := validateKey(key); err != nil {
			return err
		}
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("%w: repeated exact read key", ErrInvalid)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func validateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: empty key", ErrInvalid)
	}
	return nil
}

func validateTransaction(checks []Check, writes []Write) error {
	for _, check := range checks {
		if check.Key == "" || check.Revision < 0 {
			return fmt.Errorf("%w: invalid transaction comparison", ErrInvalid)
		}
	}
	written := make(map[string]struct{}, len(writes))
	for _, write := range writes {
		if write.Key == "" || (write.Delete && (len(write.Data) != 0 || write.LeaseID != 0)) {
			return fmt.Errorf("%w: invalid transaction write", ErrInvalid)
		}
		if _, exists := written[write.Key]; exists {
			return fmt.Errorf("%w: repeated transaction write", ErrInvalid)
		}
		written[write.Key] = struct{}{}
	}
	return nil
}
