// Package ctxlock provides cancellable lock acquisition for inspection and diagnostics.
package ctxlock

import (
	"context"
	"sync"
	"time"
)

// RLock acquires a read lock unless the caller's context ends. A contended
// inspection yields between attempts and does not enqueue on the write path.
func RLock(ctx context.Context, lock *sync.RWMutex) error {
	return acquire(ctx, lock.RLock, lock.TryRLock)
}

// Lock acquires an exclusive lock unless the caller's context ends.
func Lock(ctx context.Context, lock *sync.RWMutex) error {
	return acquire(ctx, lock.Lock, lock.TryLock)
}

func acquire(ctx context.Context, lock func(), try func() bool) error {
	if ctx.Done() == nil {
		lock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if try() {
		return nil
	}
	retry := time.NewTicker(time.Millisecond)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-retry.C:
			if err := ctx.Err(); err != nil {
				return err
			}
			if try() {
				return nil
			}
		}
	}
}
