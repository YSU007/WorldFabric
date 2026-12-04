package studio

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "distributed_world_engine/management/v1"
)

func TestProductionViewportPacerRetriesWithinSharedQuota(t *testing.T) {
	pacer := &productionStreamPacer{gate: make(chan struct{}, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var attempts []time.Time
	err := pacer.read(ctx, func(context.Context) error {
		attempts = append(attempts, time.Now())
		if len(attempts) == 1 {
			return v1.ErrRateLimited
		}
		return nil
	})
	if err != nil || len(attempts) != 2 || attempts[1].Sub(attempts[0]) < time.Second {
		t.Fatalf("upstream quota retry did not wait across its fixed window: %v %v", attempts, err)
	}

	pacer = &productionStreamPacer{gate: make(chan struct{}, 1)}
	ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	calls := 0
	err = pacer.read(ctx, func(context.Context) error { calls++; return v1.ErrRateLimited })
	if !errors.Is(err, context.DeadlineExceeded) || calls != 1 {
		t.Fatalf("expiry should stop retries, got %v after %d attempts", err, calls)
	}
}
