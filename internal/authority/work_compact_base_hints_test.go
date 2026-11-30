package authority

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type compactHintReadFunc func(context.Context, []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error)

func (f compactHintReadFunc) GetManyWithRevisionHints(ctx context.Context, hints []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
	return f(ctx, hints)
}

func TestCompactBaseHintsFallBackOnlyForKnownLimits(t *testing.T) {
	for _, tc := range []struct {
		name     string
		snapshot authoritykv.RevisionExactSnapshot
		err      error
		fallback bool
		want     error
	}{
		{name: "read-limit", err: authoritykv.ErrReadLimit, fallback: true},
		{name: "transaction-limit", err: authoritykv.ErrTransactionLimit, fallback: true},
		{name: "cluster-error", err: errors.Join(authoritykv.ErrReadLimit, authoritykv.ErrClusterChanged), want: authoritykv.ErrClusterChanged},
		{name: "cluster-response", snapshot: authoritykv.RevisionExactSnapshot{ClusterID: 2, Revision: 30}, want: authoritykv.ErrClusterChanged},
		{name: "stale-snapshot", snapshot: authoritykv.RevisionExactSnapshot{ClusterID: 1, Revision: 19}, want: ErrWorkIndexSchema},
		{name: "incomplete-proof", snapshot: authoritykv.RevisionExactSnapshot{ClusterID: 1, Revision: 30, UsedHints: true}, want: ErrWorkIndexSchema},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const key = "base/one"
			w := &WorkIndex{store: &Store{motionPages: &motionPageStore{basePrefix: "base/"}}}
			if err := w.stickyLineage.check(1); err != nil {
				t.Fatal(err)
			}
			old := &compactBaseHints{}
			original := authoritykv.Value{Key: key, Revision: 10, Data: []byte("original")}
			old.remember(original, nil)
			original.Data[0] = 'O'
			if string(old.rows[key].Data) != "original" {
				t.Fatal("cache retained mutable caller bytes")
			}
			reads := 0
			next := &compactBaseHints{}
			var stats WorkTickSampleStats
			backend := compactHintReadFunc(func(_ context.Context, hints []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
				if len(hints) != 2 || hints[0] != (authoritykv.ExactRevisionHint{Key: key, Revision: 10}) ||
					hints[1] != (authoritykv.ExactRevisionHint{Key: "control"}) {
					t.Fatalf("expected only physical base hints: %+v", hints)
				}
				return tc.snapshot, tc.err
			})
			read := w.compactBaseRead(backend, func(_ context.Context, keys []string) ([]authoritykv.Value, error) {
				reads++
				return []authoritykv.Value{{Key: key, Revision: 21, Data: []byte("updated")}}, nil
			}, 20, old, next, &stats)
			got, err := read(context.Background(), []string{key, "control"})
			if !errors.Is(err, tc.want) || stats.CompactBaseHintReads != 1 || (reads == 1) != tc.fallback {
				t.Fatalf("rows=%+v err=%v reads=%d stats=%+v", got, err, reads, stats)
			}
			if tc.fallback && (len(got) != 1 || string(next.rows[key].Data) != "updated" || stats.CompactBaseHintFallbacks != 1) {
				t.Fatalf("ordinary read did not seed next cache: rows=%+v next=%+v", got, next)
			}
			if tc.want != nil && (len(got) != 0 || len(next.rows) != 0) {
				t.Fatal("rejected proof returned data or populated next cache")
			}
		})
	}
}

func TestCompactBaseHintCacheBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		want int
	}{
		{name: "rows", size: 1, want: maxCompactBaseHints},
		{name: "bytes", size: maxCompactBaseBytes / 4, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &compactBaseHints{}
			value := make([]byte, tc.size)
			for i := 0; i < tc.want+1; i++ {
				cache.remember(authoritykv.Value{Key: fmt.Sprintf("base/%d", i), Revision: 1, Data: value}, nil)
			}
			if len(cache.rows) != tc.want || cache.bytes > maxCompactBaseBytes {
				t.Fatalf("cache budget exceeded: rows=%d bytes=%d", len(cache.rows), cache.bytes)
			}
		})
	}
}

func TestNativeCompactBaseHintsUseCurrentPagesAndScalarUpdates(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	unique, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageTopology(ctx, backend, "compact-base-hints-"+unique, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "compact-hints-one")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	first := createMover(t, store, actor, 2)
	second := createMover(t, store, actor, 4)
	sample := func() ([]Record, *MotionWriter, WorkTickSampleStats) {
		t.Helper()
		got, topology, stats, err := index.ListForCompactMotionBaseHints(ctx, actor)
		if err != nil || topology == nil || len(got.Records) != 2 {
			t.Fatalf("compact sample size=%d topology=%t error=%v", len(got.Records), topology != nil, err)
		}
		_, writer, err := topology.Topology(ctx, true)
		if err != nil {
			t.Fatal(err)
		}
		return got.Records, writer, stats
	}
	rows, writer, cold := sample()
	if cold.CompactBaseHintReads != 0 {
		t.Fatal("first sample had no eligible cache")
	}
	now := time.Now()
	moved, err := writer.Commit(ctx, rows, now, time.Second)
	if err != nil || len(moved) != 2 {
		t.Fatalf("commit motion overlay: count=%d error=%v", len(moved), err)
	}
	rows, writer, hot := sample()
	if hot.CompactBaseHintReads != 1 || hot.CompactBaseHintReused != 2 ||
		rows[0].Revision != moved[0].Revision || rows[0].State.Position != moved[0].State.Position ||
		rows[0].tickBase.physicalBase.Revision != first.Revision ||
		rows[1].tickBase.physicalBase.Revision != second.Revision {
		t.Fatalf("cached bases did not merge the latest motion page: stats=%+v rows=%+v", hot, rows)
	}
	velocity := entity.Command{Target: first.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	current, _, err := store.CommitLocalVelocity(ctx, actor, member.Cell, commandKey("new-velocity", "new base"), velocity)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Commit(ctx, rows, now, time.Second); !errors.Is(err, ErrConflict) {
		t.Fatalf("hinted sample bypassed the physical CAS after a scalar write: %v", err)
	}
	rows, _, changed := sample()
	if changed.CompactBaseHintReads != 1 || changed.CompactBaseHintReused != 1 ||
		rows[0].Revision != current.Revision || rows[0].State.Velocity != velocity.Vector ||
		rows[1].State.Position != moved[1].State.Position {
		t.Fatalf("changed base or sibling was not read correctly: stats=%+v rows=%+v", changed, rows)
	}
	member.Incarnation = "compact-hints-two"
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor = memberIdentity(member)
	_, _, replacement := sample()
	if replacement.CompactBaseHintReads != 0 {
		t.Fatal("previous member shared cache with a new incarnation")
	}
}
