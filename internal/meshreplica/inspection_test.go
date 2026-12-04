package meshreplica

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
)

func TestInspectionDeadlineDoesNotWaitForPublicationLock(t *testing.T) {
	feed := NewFeed("inspection", 2)
	feed.mu.Lock()
	defer feed.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}}
	done := make(chan error, 1)
	go func() {
		_, _, err := feed.Inspect(ctx, bounds, 10, func(ghost.Replica) {
			t.Error("expired inspection visited a replica")
		})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired feed inspection: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("inspection blocked on the publication lock")
	}
}
