// Package authoritykv defines the linearizable authority storage contract.
package authoritykv

import (
	"context"
	"errors"
	"fmt"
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
	// ErrClusterChanged means a paged proof encountered a different live cluster.
	ErrClusterChanged = fmt.Errorf("%w: authority store cluster changed", ErrUnavailable)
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

// ValueCheck requires the exact nonempty value of an existing key.
// The caller retains ownership of Data throughout the transaction.
type ValueCheck struct {
	Key  string
	Data []byte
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

// ClusterRevisionStore accepts transaction acknowledgements only from the
// requested cluster. An unidentified or different-cluster response is unsafe
// to retry, even if it reports a comparison failure.
type ClusterRevisionStore interface {
	RevisionStore
	TransactRevisionForCluster(context.Context, uint64, []Check, []Write) (bool, int64, error)
}

// ValueRevisionStore adds exact value comparisons to the same atomic
// transaction as revision comparisons. A failed comparison applies no writes.
type ValueRevisionStore interface {
	RevisionStore
	TransactValueRevision(context.Context, []Check, []ValueCheck, []Write) (bool, int64, error)
}

// ScopedStore exposes the committed revision of a prefix snapshot and reads
// multiple exact keys in a single linearizable snapshot. Missing exact keys
// are omitted. Present keys are returned in the requested order.
type ScopedStore interface {
	Store
	ListRevision(context.Context, string) ([]Value, int64, error)
	GetMany(context.Context, []string) ([]Value, error)
}

// PrefixExactStore retrieves a complete bounded prefix and exact keys from one
// linearizable revision. Prefix rows are sorted by key and absent exact keys are
// omitted in request order. An empty prefix selects all keys. The range counts
// as one operation toward MaxReadBatch. An incomplete range or a response above
// the backend's response budget returns ErrReadLimit and no partial results.
type PrefixExactStore interface {
	ScopedStore
	ListWithExact(ctx context.Context, prefix string, limit int, keys []string) (prefixRows []Value, exactRows []Value, revision int64, err error)
}

// PrefixChangesSnapshot contains the complete live modifications after a
// cursor, the unfiltered live count, and exact keys at one current revision.
// Deleted keys are omitted. On ErrReadLimit only the snapshot position may be available.
type PrefixChangesSnapshot struct {
	Revision  int64
	ClusterID uint64 // Zero if the response does not identify the cluster.
	Total     int64
	Changes   []Value
	Exact     []Value
}

type PrefixChangesStore interface {
	ScopedStore
	ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (PrefixChangesSnapshot, error)
}

// PagedStore lets readers of compact prefixes request larger pages without
// changing the store's default for payload-bearing prefixes. The entire read
// still reflects one committed revision.
type PagedStore interface {
	ScopedStore
	ListRevisionWithPageSize(context.Context, string, int) ([]Value, int64, error)
}

// IdentifiedSnapshot carries values and the storage identity of the same read.
type IdentifiedSnapshot struct {
	Values    []Value
	Revision  int64
	ClusterID uint64
	// MemberID identifies the member serving an exact read when reported by
	// the backend. Zero means unavailable, including for paged reads.
	MemberID uint64
}

// IdentifiedStore is an optional reader for proofs spanning multiple snapshots.
// Successful reads have a nonzero ClusterID. All pages of a prefix agree on
// that identity even when a compacted continuation requires restarting.
type IdentifiedStore interface {
	ListIdentifiedPrefix(context.Context, string, int) (IdentifiedSnapshot, error)
	GetManyWithIdentity(context.Context, []string) (IdentifiedSnapshot, error)
}

// ChangedStore reads keys whose modification revision exceeds after. Success
// proves that every requested key exists in one linearizable snapshot at the
// returned revision. A missing key invalidates the entire read.
type ChangedStore interface {
	ScopedStore
	GetManyAfter(ctx context.Context, keys []string, after int64) ([]Value, int64, error)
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

func validateValueChecks(checks []ValueCheck) error {
	for _, check := range checks {
		if check.Key == "" || len(check.Data) == 0 {
			return fmt.Errorf("%w: value comparison requires a key and nonempty bytes", ErrInvalid)
		}
	}
	return nil
}
