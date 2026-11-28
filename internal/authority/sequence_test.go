package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/internal/authoritykv"
)

func TestSatisfiedEntityIDFloorStillProvesPlacementMode(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	const namespace = "compact-sequence-proof"
	compact, err := OpenStickyMotionPageTopology(ctx, kv, namespace, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	if floor, err := compact.RaiseEntityIDFloor(ctx, 10); err != nil || floor != 10 {
		t.Fatalf("reserve compact ID floor: %d %v", floor, err)
	}
	_, revision, err := compact.readEntitySequence(ctx)
	if err != nil || revision == 0 {
		t.Fatalf("load reserved floor: %d %v", revision, err)
	}
	legacy, err := New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.RaiseEntityIDFloor(ctx, 5); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("incompatible store accepted a satisfied floor: %v", err)
	}
	if floor, err := compact.RaiseEntityIDFloor(ctx, 7); err != nil || floor != 10 {
		t.Fatalf("repeat compact ID floor: %d %v", floor, err)
	}
	if current, latest, err := compact.readEntitySequence(ctx); err != nil || current != 10 || latest != revision {
		t.Fatalf("read-only reservation mutated sequence: %d %d %v", current, latest, err)
	}
}
