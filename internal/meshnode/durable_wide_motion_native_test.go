package meshnode

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type capturedNativeMotion struct {
	*authoritykv.Etcd
	checkCounts, writeCounts []int
	rejections               int
	dropNext                 bool
}

func (kv *capturedNativeMotion) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	kv.checkCounts = append(kv.checkCounts, len(checks))
	kv.writeCounts = append(kv.writeCounts, len(writes))
	ok, revision, err := kv.Etcd.TransactRevision(ctx, checks, writes)
	if errors.Is(err, authoritykv.ErrTransactionLimit) {
		kv.rejections++
	}
	if kv.dropNext && ok && revision > 0 && err == nil {
		kv.dropNext = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func TestNativeWideMotionTick(t *testing.T) {
	const movers = 143
	for _, tc := range []struct {
		name, endpoint        string
		readBudget, size      int
		checks, writes        []int
		rejections            int
		fused, limited, retry bool
	}{
		{"control", os.Getenv("DWE_TEST_WIDE_MOTION_ETCD"), 96, 94,
			[]int{96, 51}, []int{94, 49}, 0, false, false, false},
		{"wide", os.Getenv("DWE_TEST_WIDE_MOTION_ETCD"), 192, 190,
			[]int{145}, []int{143}, 0, true, false, true},
		{"default_server_fallback", os.Getenv("DWE_TEST_DEFAULT_MOTION_ETCD"), 192, 190,
			[]int{145, 73, 74}, []int{143, 71, 72}, 1, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.endpoint == "" {
				t.Skip("set DWE_TEST_WIDE_MOTION_ETCD with --max-txn-ops=256 and DWE_TEST_DEFAULT_MOTION_ETCD with the default limit")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			store, err := authoritykv.NewEtcdWithFusedReadBudget([]string{tc.endpoint}, nil, tc.readBudget)
			if err != nil {
				t.Fatal(err)
			}
			kv := &capturedNativeMotion{Etcd: store}
			n := newTickFixtureWithWorkIndex(t, kv, true)
			n.config.DurableMotionBatchSize = tc.size
			n.config.FusedWorkReadBudget = tc.readBudget
			n.config.FusedWorkTickRead, n.config.RevisionHintedWorkRead = true, true
			n.config.DurableMotionAckVelocity = true
			for range movers {
				tickMover(t, n)
			}
			if err := n.tick(ctx); err != nil {
				t.Fatal(err)
			}
			kv.checkCounts, kv.writeCounts, kv.rejections = nil, nil, 0
			if err := n.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(kv.checkCounts, tc.checks) || !slices.Equal(kv.writeCounts, tc.writes) || kv.rejections != tc.rejections {
				t.Fatalf("native transactions: checks=%v writes=%v rejections=%d", kv.checkCounts, kv.writeCounts, kv.rejections)
			}
			stats := &n.load.workTickSample
			if (stats.fusionUsed.Load() == 1) != tc.fused || (stats.fusionLimited.Load() == 1) != tc.limited {
				t.Fatalf("native fused read used=%d limit=%d", stats.fusionUsed.Load(), stats.fusionLimited.Load())
			}
			if tc.fused && stats.revisionHintVerified.Load() != movers {
				t.Fatalf("native read proved %d canonical revisions, want %d", stats.revisionHintVerified.Load(), movers)
			}
			for id := foundation.EntityID(1); id <= movers; id++ {
				row := readTickMover(t, n, id)
				if row.State.Version != 3 || row.State.ViewVersion != 3 || row.State.Position.X != .002 ||
					n.known[id].revision != row.Revision {
					t.Fatalf("expected exactly two acknowledged steps: %+v", row)
				}
			}
			t.Logf("native transactions checked %v and wrote %v rows, rejections=%d fused=%t", kv.checkCounts, kv.writeCounts, kv.rejections, tc.fused)

			if !tc.retry {
				return
			}
			kv.checkCounts, kv.writeCounts = nil, nil
			kv.dropNext = true
			if err := n.tick(ctx); !errors.Is(err, authoritykv.ErrResultUnknown) {
				t.Fatalf("lost etcd acknowledgement returned %v", err)
			}
			if !slices.Equal(kv.checkCounts, tc.checks) || !slices.Equal(kv.writeCounts, tc.writes) {
				t.Fatalf("uncertain request performed extra writes: %v / %v", kv.checkCounts, kv.writeCounts)
			}
			if _, found := n.velocityProofs.take(1, time.Now()); found {
				t.Fatal("uncertain write became eligible for velocity proofs")
			}
			for id := foundation.EntityID(1); id <= movers; id++ {
				row := readTickMover(t, n, id)
				if row.State.Version != 4 || row.State.Position.X != .003 || n.known[id].revision >= row.Revision {
					t.Fatalf("uncertain step was replayed or prematurely projected: %+v", row)
				}
			}
			if err := n.tick(ctx); err != nil {
				t.Fatal(err)
			}
			for id := foundation.EntityID(1); id <= movers; id++ {
				row := readTickMover(t, n, id)
				if row.State.Version != 5 || row.State.Position.X != .004 || n.known[id].revision != row.Revision {
					t.Fatalf("fresh tick did not reconcile exact previous-step outcome: %+v", row)
				}
			}
			if counters := &n.load.motionBatches; counters.unknown.Load() != 1 || counters.splits.Load() != 0 {
				t.Fatal("uncertain batch was not reported as a single unresolved operation")
			}
		})
	}
}
