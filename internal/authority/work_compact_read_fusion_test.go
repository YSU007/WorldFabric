package authority

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type compactReadCounts struct {
	markers, fused, hinted, exact int
}

func (c compactReadCounts) total() int {
	return c.markers + c.fused + c.hinted + c.exact
}

type compactFusionCountingEtcd struct {
	*authoritykv.Etcd
	t       *testing.T
	counts  compactReadCounts
	replace bool
}

func (s *compactFusionCountingEtcd) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int,
	keys []string,
) (authoritykv.PrefixChangesSnapshot, error) {
	s.counts.markers++
	return s.Etcd.ListPrefixChanges(ctx, prefix, after, limit, keys)
}

func (s *compactFusionCountingEtcd) ListPrefixChangesWithRevisionHints(ctx context.Context, prefix string, after int64, limit int,
	hints []authoritykv.ExactRevisionHint,
) (authoritykv.PrefixChangesSnapshot, authoritykv.RevisionExactSnapshot, error) {
	s.counts.fused++
	if len(hints)+2 > authoritykv.MaxReadBatch {
		s.t.Fatalf("fused request exceeded physical operation limit: %d", len(hints)+2)
	}
	delta, exact, err := s.Etcd.ListPrefixChangesWithRevisionHints(ctx, prefix, after, limit, hints)
	if err == nil && s.replace {
		delta.ClusterID ^= 1 << 63
		exact.ClusterID = delta.ClusterID
	}
	return delta, exact, err
}

func (s *compactFusionCountingEtcd) GetManyWithRevisionHints(ctx context.Context, hints []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
	s.counts.hinted++
	return s.Etcd.GetManyWithRevisionHints(ctx, hints)
}

func (s *compactFusionCountingEtcd) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	s.counts.exact++
	return s.Etcd.GetManyWithIdentity(ctx, keys)
}

func TestNativeCompactReadFusionPreservesWorkAndFences(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	for _, movers := range []int{2, 100} {
		t.Run(fmt.Sprintf("%d movers", movers), func(t *testing.T) {
			etcd, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			backend := &compactFusionCountingEtcd{Etcd: etcd, t: t}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			unique, err := newFence()
			if err != nil {
				t.Fatal(err)
			}
			store, err := OpenStickyMotionPageTopology(ctx, backend, "compact-fusion-"+unique, stickyBoundaryShape())
			if err != nil {
				t.Fatal(err)
			}
			index, err := store.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			member := testMember("one", "west", "compact-fusion-one")
			if err := store.Attach(ctx, member); err != nil {
				t.Fatal(err)
			}
			actor := memberIdentity(member)
			idle, err := store.Create(ctx, actor, entity.Spec{Kind: "stationary", Position: foundation.Vec2{X: 1}})
			if err != nil {
				t.Fatal(err)
			}
			first := createMover(t, store, actor, 3)
			for i := 1; i < movers; i++ {
				createMover(t, store, actor, 2)
			}

			read := func(fuse bool) (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
				t.Helper()
				sample := index.ListForCompactMotionBaseHints
				if fuse {
					sample = index.ListForCompactMotionReadFusion
				}
				got, topology, stats, err := sample(ctx, actor)
				if err != nil || topology == nil || len(got.Records) != movers+1 {
					t.Fatalf("sample fuse=%v count=%d topology=%t stats=%+v err=%v", fuse, len(got.Records), topology != nil, stats, err)
				}
				_, writer, err := topology.Topology(ctx, true)
				if err != nil {
					t.Fatal(err)
				}
				return got, writer, stats
			}
			read(false)
			backend.counts = compactReadCounts{}
			plain, _, _ := read(false)
			baseline := backend.counts
			backend.counts = compactReadCounts{}
			fused, writer, stats := read(true)
			if stats.CompactReadFusionUses != 1 || stats.CompactReadFusionAttempts != 1 ||
				stats.CompactReadFusionFallbacks != 0 || stats.CompactBaseHintReused != movers ||
				backend.counts.fused != 1 || backend.counts.markers != 0 ||
				backend.counts.total() != baseline.total()-1 || !slices.Equal(fused.Indexed, plain.Indexed) {
				t.Fatalf("expected one less backend request: baseline=%+v fused=%+v stats=%+v", baseline, backend.counts, stats)
			}
			for i, row := range fused.Records {
				if row.Revision != plain.Records[i].Revision || row.State.Position != plain.Records[i].State.Position {
					t.Fatalf("fused changed work row %d", row.Authority.Entity)
				}
			}

			now := time.Now()
			if _, err := writer.Commit(ctx, fused.Records[1:2], now, time.Second); err != nil {
				t.Fatalf("fused proof could not commit current page: %v", err)
			}
			afterMove, writer, stats := read(true)
			if stats.CompactReadFusionUses != 1 || afterMove.Records[1].State.Position.X <= first.State.Position.X {
				t.Fatalf("fused proof used an older page: rows=%d stats=%+v", len(afterMove.Records), stats)
			}

			velocity := entity.Command{Target: idle.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
			_, _, err = store.CommitLocalVelocity(ctx, actor, member.Cell, commandKey("start-moving", "start first sorted row"), velocity)
			if err != nil {
				t.Fatal(err)
			}
			newIndex, _, stats := read(true)
			if stats.CompactReadFusionUses != 0 || stats.CompactReadFusionFallbacks != 1 ||
				newIndex.Records[0].State.Velocity != velocity.Vector {
				t.Fatalf("changed first batch did not use the canonical read: stats=%+v", stats)
			}

			velocity.Target = first.Authority.Entity
			if _, _, err := store.CommitLocalVelocity(ctx, actor, member.Cell, commandKey("change-velocity", "advance sampled base"), velocity); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Commit(ctx, afterMove.Records[1:2], now.Add(time.Second), time.Second); !errors.Is(err, ErrConflict) {
				t.Fatalf("changed base accepted an obsolete physical fence: %v", err)
			}
			currentRows, _, stats := read(true)
			if stats.CompactReadFusionUses != 1 || currentRows.Records[1].State.Velocity != velocity.Vector {
				t.Fatalf("fused reads did not accept a changed exact base: stats=%+v", stats)
			}

			backend.replace = true
			for i := range 2 {
				backend.counts = compactReadCounts{}
				_, proof, _, err := index.ListForCompactMotionReadFusion(ctx, actor)
				if proof != nil || !errors.Is(err, authoritykv.ErrClusterChanged) ||
					backend.counts.total() != 1-i {
					t.Fatalf("lineage replacement was not terminal: proof=%t counts=%+v err=%v", proof != nil, backend.counts, err)
				}
			}
		})
	}
}
