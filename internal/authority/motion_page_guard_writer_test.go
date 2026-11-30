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
	"distributed_world_engine/protocol/mesh"
)

func guardedMotionFixture(t *testing.T) (*Store, *WorkIndex, mesh.Identity, *compactVelocityWitness) {
	t.Helper()
	return guardedMotionFixtureWithWire(t, false)
}

func guardedMotionFixtureWithWire(t *testing.T, wireV2 bool) (*Store, *WorkIndex, mesh.Identity, *compactVelocityWitness) {
	t.Helper()
	ctx := context.Background()
	backend := &compactVelocityWitness{compactVelocityBackend: authoritykv.NewMemory()}
	open := OpenStickyMotionPageGuardTopology
	if wireV2 {
		open = OpenStickyMotionPageGuardTopologyV2
	}
	store, err := open(ctx, backend, "test-motion-page-guard", stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "page-guard-one")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	return store, index, memberIdentity(member), backend
}

func guardedMotionSample(t *testing.T, store *Store, index *WorkIndex, actor mesh.Identity, count int) (*MotionWriter, []Record) {
	t.Helper()
	ctx := context.Background()
	sample, err := index.List(ctx, actor.Node, true)
	if err != nil || len(sample.Records) != count {
		t.Fatalf("guarded motion inventory: %d records, err=%v", len(sample.Records), err)
	}
	writer, err := store.PrepareMotion(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	return writer, sample.Records
}

func TestPageGuardMotionConfirmsLargeBatchInOneCAS(t *testing.T) {
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixture(t)
	const count = 143
	for range count {
		createMover(t, store, actor, 2)
	}
	writer, records := guardedMotionSample(t, store, index, actor, count)
	attempts := backend.attempts
	proofs := make(map[foundation.EntityID]MotionVelocityProof)
	updated, used, err := writer.TryCommitPageGuarded(ctx, records, time.Now(), time.Second,
		func(id foundation.EntityID, proof MotionVelocityProof) { proofs[id] = proof })
	if err != nil || !used || len(updated) != count || len(proofs) != count {
		t.Fatalf("guarded motion result: rows=%d proofs=%d guarded=%t error=%v", len(updated), len(proofs), used, err)
	}
	// Both cohorts use one page check and one guard check. Member, topology
	// and the placement writer fence cover the whole transaction.
	if backend.attempts != attempts+1 || len(backend.checks) != 7 || len(backend.writes) != 2 {
		t.Fatalf("guarded motion used %d transactions, %d checks, %d writes",
			backend.attempts-attempts, len(backend.checks), len(backend.writes))
	}
	revision := updated[0].Revision
	for i, row := range updated {
		proof := proofs[row.Authority.Entity]
		if row.Revision != revision || row.State.Position.X != 3 || row.State.Version != records[i].State.Version+1 ||
			proof.compact == nil || proof.compact.base != records[i].tickBase.physicalBase ||
			proof.compact.page.check.Revision != revision {
			t.Fatalf("guarded motion row %d was not durably acknowledged at revision %d", i, revision)
		}
	}
}

func TestPageGuardMotionKnownGuardConflictAndUnknownCommit(t *testing.T) {
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixture(t)
	first := createMover(t, store, actor, 2)
	createMover(t, store, actor, 3)
	writer, rows := guardedMotionSample(t, store, index, actor, 2)
	guard := store.motionPages.baseGuardKey(actor.Node, first.Authority.Entity)
	backend.beforeCAS = func() {
		// A same-cohort guard mutation alone invalidates the optimized CAS.
		if ok, err := backend.compactVelocityBackend.Transact(ctx, nil, []authoritykv.Write{{Key: guard, Data: []byte{1}}}); !ok || err != nil {
			t.Fatalf("advance page guard: %t %v", ok, err)
		}
	}
	attempts := backend.attempts
	now := time.Now()
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); err != nil || used || len(result) != 0 ||
		backend.attempts != attempts+1 {
		t.Fatalf("known guard conflict: rows=%d guarded=%t attempts=%d error=%v", len(result), used, backend.attempts-attempts, err)
	}
	writer, rows = guardedMotionSample(t, store, index, actor, 2)
	backend.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision == 0 || err != nil {
			t.Fatalf("hook did not witness a durable commit: %t %d %v", applied, revision, err)
		}
		return true, revision, context.DeadlineExceeded
	}
	attempts = backend.attempts
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); !errors.Is(err, authoritykv.ErrResultUnknown) ||
		used || len(result) != 0 || backend.attempts != attempts+1 {
		t.Fatalf("unknown commit: rows=%d guarded=%t attempts=%d error=%v", len(result), used, backend.attempts-attempts, err)
	}
	current, err := store.Get(ctx, first.Authority.Entity)
	if err != nil || current.State.Position.X != 3 || current.State.Version != first.State.Version+1 {
		t.Fatalf("unknown guarded motion did not commit exactly once: %+v %v", current, err)
	}
}

func TestPageGuardMotionLegacyNoOpsAdvanceGuardOnce(t *testing.T) {
	ctx := context.Background()
	store, index, actor, backend := guardedMotionFixture(t)
	for range 2 {
		if _, err := store.Create(ctx, actor, entity.Spec{
			Kind: "rounds-to-no-op", Position: foundation.Vec2{X: 5}, Velocity: foundation.Vec2{X: math.SmallestNonzeroFloat64},
		}); err != nil {
			t.Fatal(err)
		}
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 2)
	now := time.Now()
	attempts := backend.attempts
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); err != nil || used || len(result) != 0 ||
		backend.attempts != attempts {
		t.Fatalf("rounded no-op must fall back before CAS: rows=%d guarded=%t attempts=%d error=%v", len(result), used, backend.attempts-attempts, err)
	}
	updated, err := writer.Commit(ctx, rows, now, time.Second)
	if err != nil || len(updated) != 2 || backend.attempts != attempts+1 || len(backend.writes) != 3 {
		t.Fatalf("duplicate guarded base updates: rows=%d attempts=%d writes=%d error=%v", len(updated), backend.attempts-attempts, len(backend.writes), err)
	}
	guard := store.motionPages.baseGuardKey(actor.Node, rows[0].Authority.Entity)
	raw, found, err := backend.Get(ctx, guard)
	if err != nil || !found || raw.Revision != updated[0].Revision || raw.Revision != updated[1].Revision {
		t.Fatalf("merged guard write did not share the base mutation revision: %+v %t %v", raw, found, err)
	}
}
