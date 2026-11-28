package authority

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestCompactMotionWorkProofAndRoundedNoOp(t *testing.T) {
	ctx := context.Background()
	store, err := OpenStickyMotionPageTopology(ctx, authoritykv.NewMemory(), "compact-work-sample", stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	work, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "compact-work")
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(west)
	mover := createMover(t, store, actor, 2)
	rounded, err := store.Create(ctx, actor, entity.Spec{
		Kind: "rounded-mover", Position: foundation.Vec2{X: 5}, Velocity: foundation.Vec2{X: math.SmallestNonzeroFloat64},
	})
	if err != nil {
		t.Fatal(err)
	}
	sample, topology, _, err := work.ListForTick(ctx, actor, true)
	if err != nil || len(sample.Records) != 2 || topology == nil {
		t.Fatalf("work sample: records=%d topology=%t error=%v", len(sample.Records), topology != nil, err)
	}
	_, writer, err := topology.Topology(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if captured := sample.Records[0].tickBase; captured == nil || captured.physicalBase.Revision != mover.Revision ||
		captured.compactPage.check.Key == "" || captured.compactPage.check.Revision != 0 {
		t.Fatalf("sample did not retain physical compare inputs: %+v", captured)
	}
	step := time.Second
	now := time.Now()
	written, err := writer.Commit(ctx, sample.Records, now, step)
	if err != nil || len(written) != 2 || written[0].State.Position.X != 3 ||
		written[1].State.Version != rounded.State.Version || written[1].State.Position != rounded.State.Position ||
		written[0].Revision != written[1].Revision {
		t.Fatalf("move with rounded no-op: %+v %v", written, err)
	}
	if _, err := writer.Commit(ctx, sample.Records, now, step); !errors.Is(err, ErrConflict) {
		t.Fatalf("reused work proof after movement: %v", err)
	}
	if _, err := writer.Commit(ctx, []Record{sample.Records[0], sample.Records[0]}, now, step); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("duplicate record: %v", err)
	}
	for _, expected := range written {
		actual, err := store.Get(ctx, expected.Authority.Entity)
		if err != nil || actual.Revision != expected.Revision || actual.State.Position != expected.State.Position {
			t.Fatalf("canonical readback of motion result: %+v %v", actual, err)
		}
	}
}
