package authority

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestCompactMotionWorkProofAndRoundedNoOp(t *testing.T) {
	ctx := context.Background()
	kv := &revisionedWorkPageKV{observedWorkKV: &observedWorkKV{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyMotionPageTopology(ctx, kv, "compact-work-sample", stickyBoundaryShape())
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
	if len(kv.pageSizes) != 1 || kv.pageSizes[0] != workTickMarkerPage {
		t.Fatalf("compact motion lost the scoped marker page budget: %v", kv.pageSizes)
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

func TestCompactMotionSplitRebasesOnlyUnchangedSiblings(t *testing.T) {
	testCompactMotionSplit(t, authoritykv.NewMemory())
}

func TestNativeCompactMotionSplitRebasesOnlyUnchangedSiblings(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	etcd, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testCompactMotionSplit(t, etcd)
}

func testCompactMotionSplit(t *testing.T, backend authoritykv.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	unique, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageTopology(ctx, backend, "compact-split-"+unique, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	work, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "compact-split")
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(west)
	const movers = MaxMotionBatch
	for range movers {
		createMover(t, store, actor, 2)
	}

	// Repeat with existing active overlays. A page revision alone must not
	// invalidate an untouched sibling, even when its logical revision was the page.
	for tick := 1; tick <= 2; tick++ {
		sample, topology, _, err := work.ListForTick(ctx, actor, true)
		if err != nil || len(sample.Records) != movers || topology == nil {
			t.Fatalf("work sample: records=%d topology=%t error=%v", len(sample.Records), topology != nil, err)
		}
		_, writer, err := topology.Topology(ctx, true)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		fits := writer.FittingBatch(sample.Records)
		if fits >= movers || fits <= 0 {
			t.Fatalf("expected a physical comparison budget split, got %d", fits)
		}
		first, err := writer.Commit(ctx, sample.Records[:fits], now, time.Second)
		if err != nil || len(first) != fits {
			t.Fatalf("first batch at tick %d: %d %v", tick, len(first), err)
		}

		// A scalar write to one sibling remains a conflict after page rebase.
		last := sample.Records[movers-1].Authority.Entity
		current, err := store.Get(ctx, last)
		if err != nil {
			t.Fatal(err)
		}
		scalar, err := store.Commit(ctx, actor, current, Update{State: current.State})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Commit(ctx, sample.Records[fits:], now, time.Second); !errors.Is(err, ErrConflict) {
			t.Fatalf("stale scalar base admitted: %v", err)
		}
		for _, index := range []int{0, movers - 1} {
			if _, err := writer.Commit(ctx, sample.Records[index:index+1], now, time.Second); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale record %d admitted: %v", index, err)
			}
		}
		remainder, err := writer.Commit(ctx, sample.Records[fits:movers-1], now, time.Second)
		if err != nil || len(remainder) != movers-fits-1 {
			t.Fatalf("untouched siblings: %d %v", len(remainder), err)
		}
		actual, err := store.Get(ctx, last)
		if err != nil || actual.Revision != scalar.Revision || actual.State.Position != scalar.State.Position {
			t.Fatalf("scalar materialization lost: %+v %v", actual, err)
		}
		for i, row := range append(first, remainder...) {
			if row.State.Position.X != 2+float64(tick) || row.State.Version != 1+foundation.Version(tick) {
				t.Fatalf("entity %d moved more or less than once at tick %d: %+v", i, tick, row)
			}
		}
	}
}
