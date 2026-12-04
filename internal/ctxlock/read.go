// Package ctxlock provides cancellable read acquisition for inspection paths.
package ctxlock

import (
	"context"
	"sync"
	"time"
)

// RLock acquires a read lock unless the caller's context ends. A contended
// inspection yields between attempts and does not enqueue on the write path.
func RLock(ctx context.Context, lock *sync.RWMutex) error {
	if ctx.Done() == nil {
		lock.RLock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if lock.TryRLock() {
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
			if lock.TryRLock() {
				return nil
			}
		}
	}
}
