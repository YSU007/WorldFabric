package authority

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestSampledWidePageBudgetConsecutiveCommits(t *testing.T) {
	testSampledWidePageBudgetConsecutiveCommits(t, authoritykv.NewMemory())
}

func TestNativeSampledWidePageBudgetConsecutiveCommits(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testSampledWidePageBudgetConsecutiveCommits(t, kv)
}

func openSampledWideBudgetFixture(t *testing.T, kv compactVelocityBackend) (*Store, *WorkIndex, mesh.Identity, *compactVelocityWitness) {
	t.Helper()
	ctx := context.Background()
	id, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	backend := &compactVelocityWitness{compactVelocityBackend: kv}
	store, err := OpenStickyMotionPageGuardTopologyV2Wide(ctx, backend, "sampled-wide-budget-"+id, stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "sampled-wide-budget-worker")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	return store, index, memberIdentity(member), backend
}

func testSampledWidePageBudgetConsecutiveCommits(t *testing.T, kv compactVelocityBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, index, owner, backend := openSampledWideBudgetFixture(t, kv)
	const pages, count = 20, 1250
	for page := range pages {
		if _, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(page*WideMotionPageWidth)); err != nil {
			t.Fatal(err)
		}
		rows := count / pages
		if page < count%pages {
			rows++
		}
		for range rows {
			createMover(t, store, owner, 2)
		}
	}
	now := time.Now()
	for tick := range 3 {
		writer, rows := guardedMotionSample(t, store, index, owner, count)
		if prefix := writer.FittingV2PageGuardedBatch(rows, nil, now, time.Second); prefix >= count {
			t.Fatalf("original planner unexpectedly admitted all %d rows", prefix)
		}
		writer.EnableSampledPageGuardBudget()
		if prefix := writer.FittingV2PageGuardedBatch(rows, nil, now, time.Second); prefix != count {
			t.Fatalf("tick %d: sampled sparse pages admitted %d rows, want %d", tick, prefix, count)
		}
		attempts := backend.attempts
		var wantErr error
		if tick == 2 {
			backend.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
				if !applied || revision == 0 || err != nil {
					t.Fatalf("expected a committed batch before dropping its ACK: %t %d %v", applied, revision, err)
				}
				return false, 0, authoritykv.ErrResultUnknown
			}
			wantErr = authoritykv.ErrResultUnknown
		}
		updated, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil)
		if !errors.Is(err, wantErr) || applied != (wantErr == nil) || backend.attempts != attempts+1 ||
			len(backend.checks) != 3+2*pages || len(backend.writes) != pages {
			t.Fatalf("tick %d: applied=%t err=%v calls=%d checks=%d writes=%d",
				tick, applied, err, backend.attempts-attempts, len(backend.checks), len(backend.writes))
		}
		checkEnvelope(t, backend)
		if wantErr == nil {
			if len(updated) != count {
				t.Fatalf("tick %d: applied %d rows, want %d", tick, len(updated), count)
			}
			for i, row := range updated {
				if row.Revision != updated[0].Revision || row.State.Position.X != float64(3+tick) ||
					row.State.Version != rows[i].State.Version+1 || row.Fencing != rows[i].Fencing {
					t.Fatalf("tick %d row %d: motion result or authority changed unexpectedly: %+v", tick, i, row)
				}
			}
		} else {
			if updated != nil {
				t.Fatal("unconfirmed results were published")
			}
			if replayed, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); err != nil || applied || replayed != nil {
				t.Fatalf("stale sample was not fenced after unknown ACK: applied=%t err=%v", applied, err)
			}
		}
	}
	_, rows := guardedMotionSample(t, store, index, owner, count)
	for _, row := range rows {
		if row.State.Position.X != 5 || row.State.Version != 4 {
			t.Fatalf("motion was lost or applied again to entity %d after unknown ACK", row.Authority.Entity)
		}
	}
}

func TestSampledWidePageBudgetConservativeCoverageAndSplitting(t *testing.T) {
	ctx := context.Background()
	store, index, owner, backend := openSampledWideBudgetFixture(t, authoritykv.NewMemory())
	const pages = 47
	for page := range pages {
		if _, err := store.RaiseEntityIDFloor(ctx, foundation.EntityID(page*WideMotionPageWidth)); err != nil {
			t.Fatal(err)
		}
		createMover(t, store, owner, 2)
		createMover(t, store, owner, 2)
	}
	writer, rows := guardedMotionSample(t, store, index, owner, 2*pages)
	now := time.Now()
	writer.EnableSampledPageGuardBudget()
	prefix := writer.FittingV2PageGuardedBatch(rows, nil, now, time.Second)
	if prefix != 92 {
		t.Fatalf("sampled planner exceeded or underused the compare budget: %d rows", prefix)
	}
	mixed := append([]Record(nil), rows...)
	for i := range mixed {
		if i%2 == 0 {
			continue
		}
		base := *mixed[i].tickBase
		base.compactPage.check.Revision++
		mixed[i].tickBase = &base
	}
	if prefix := writer.FittingV2PageGuardedBatch(mixed, nil, now, time.Second); prefix != 36 {
		t.Fatalf("mixed sampled page revisions must retain the full page reservation, got %d rows", prefix)
	}
	for i := 1; i < len(mixed); i += 2 {
		mixed[i].tickBase = nil
	}
	if prefix := writer.FittingV2PageGuardedBatch(mixed, nil, now, time.Second); prefix != 36 {
		t.Fatalf("missing page coverage must retain the full page reservation, got %d rows", prefix)
	}
	attempts := backend.attempts
	for _, batch := range [][]Record{rows[:prefix], rows[prefix:]} {
		if updated, applied, err := writer.TryCommitPageGuarded(ctx, batch, now, time.Second, nil); !applied ||
			err != nil || len(updated) != len(batch) {
			t.Fatalf("page-aligned split did not commit: applied=%t err=%v", applied, err)
		}
		checkEnvelope(t, backend)
	}
	if backend.attempts != attempts+2 {
		t.Fatalf("expected two transactions across the fitted and remaining page cohorts, got %d", backend.attempts-attempts)
	}
	// The old sample predates our own confirmed tail. Its full page must be reserved.
	tail := rows[prefix:]
	key, guard := tail[0].tickBase.compactPage.check.Key, tail[0].tickBase.compactPage.baseGuard.Key
	if count := writer.sampledPageGuardRows(tail, key, guard); count != WideMotionPageWidth {
		t.Fatalf("an older sampled page used a tight budget despite a newer acknowledged tail: %d", count)
	}
}

func checkEnvelope(t *testing.T, backend *compactVelocityWitness) {
	t.Helper()
	size := 0
	for _, check := range backend.checks {
		size += len(check.Key)
	}
	for _, write := range backend.writes {
		size += len(write.Key) + len(write.Data)
	}
	if len(backend.checks) > maxMotionOperationsPerList || len(backend.writes) > maxMotionOperationsPerList || size > maxMotionBytes {
		t.Fatalf("submitted transaction exceeds unchanged limits: checks=%d writes=%d bytes=%d",
			len(backend.checks), len(backend.writes), size)
	}
}
