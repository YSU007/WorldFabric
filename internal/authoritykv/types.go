// Package authoritykv defines the linearizable authority storage contract.
package authoritykv

import (
	"context"
	"errors"
	"fmt"
)

var (
	ErrInvalid       = errors.New("invalid authority store input")
	ErrRejected      = errors.New("authority store rejected request")
	ErrUnavailable   = errors.New("authority store unavailable")
	ErrResultUnknown = errors.New("authority transaction result unknown")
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
