package authority

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeCompactGuardReuseRebasesOnlyConfirmedCurrentCache(t *testing.T) {
	t.Run("wire-v1", func(t *testing.T) {
		testNativeCompactGuardReuseRebasesOnlyConfirmedCurrentCache(t, OpenStickyMotionPageGuardTopology, 0)
	})
	t.Run("wire-v2-wide", func(t *testing.T) {
		open := func(ctx context.Context, kv authoritykv.Store, namespace string, layout mesh.Topology) (*Store, error) {
			return OpenStickyMotionPageGuardTopologyV2Wide(ctx, kv, namespace, layout, nil)
		}
		testNativeCompactGuardReuseRebasesOnlyConfirmedCurrentCache(t, open, motionPageWidth)
	})
}

func testNativeCompactGuardReuseRebasesOnlyConfirmedCurrentCache(t *testing.T,
	open func(context.Context, authoritykv.Store, string, mesh.Topology) (*Store, error), floor foundation.EntityID,
) {
	t.Helper()
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	backend := &nativeMotionPageKV{Etcd: kv}
	store, err := open(ctx, backend, "compact-guard-rebase-"+tag, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "rebase-west")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	first, err := store.Create(ctx, actor, entity.Spec{Kind: "player",
		Position: foundation.Vec2{X: 3}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte("1")}}})
	if err != nil {
		t.Fatal(err)
	}
	id := first.Authority.Entity
	if floor != 0 {
		if _, err := store.RaiseEntityIDFloor(ctx, floor); err != nil {
			t.Fatal(err)
		}
	}
	other := createMover(t, store, actor, 3)
	backend.pageKey = store.motionPages.pageKey(actor.Node, id)
	read := func() (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
		t.Helper()
		snapshot, topology, stats, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
		if err != nil || len(snapshot.Records) != 2 || topology == nil {
			t.Fatalf("rebase sample: records=%d topology=%t error=%v", len(snapshot.Records), topology != nil, err)
		}
		_, writer, err := topology.Topology(ctx, true)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot, writer, stats
	}
	now := time.Now().UTC()
	commit := func(writer *MotionWriter, snapshot WorkSnapshot, commandID string, velocity float64) ([]Record, bool, error) {
		input := MotionVelocityInput{
			Key:       commandKey(commandID, commandID),
			Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
			Command:   entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: velocity}},
		}
		return writer.TryCommitPageGuardedInputs(ctx, snapshot.Records, []MotionVelocityInput{input}, now, time.Second, nil)
	}

	snapshot, writer, _ := read()
	initial := index.cached.Load()
	markers := index.stickyMarkers.Load()
	beforeGuard := initial.compactGuardBases.rows[id].guard
	updated, applied, err := commit(writer, snapshot, "one", -1)
	if err != nil || !applied {
		t.Fatalf("acknowledged mixed commit: %t %v", applied, err)
	}
	afterCommit := index.cached.Load()
	revision := updated[0].Revision
	physical := afterCommit.compactGuardBases.rows[id]
	unchanged := afterCommit.compactGuardBases.rows[other.Authority.Entity]
	if afterCommit == initial || index.stickyMarkers.Load() != markers || afterCommit.revision != initial.revision ||
		initial.compactGuardBases.rows[id].guard != beforeGuard || physical.guard != revision ||
		physical.record.Revision != revision || unchanged.guard != revision || unchanged.record.Revision != other.Revision {
		t.Fatal("acknowledged commit did not rebase only its exact work cache")
	}
	updated[0].State.Components["health"].Data[0] = '0'
	snapshot, writer, stats := read()
	if stats.CompactGuardReuseFullSamples != 1 || stats.CompactGuardReuseRebasedRows != 2 || stats.CanonicalRequests != 0 ||
		snapshot.Records[0].State.Position.X != 2 || snapshot.Records[0].State.Velocity.X != -1 ||
		string(snapshot.Records[0].State.Components["health"].Data) != "1" || snapshot.Records[1].State.Position.X != 4 {
		t.Fatalf("rebased witness did not materialize new base and current page: %+v", stats)
	}

	read()
	newerCache := index.cached.Load()
	if _, applied, err := commit(writer, snapshot, "two", 1); err != nil || !applied {
		t.Fatalf("later cache should not reject the fenced write: %t %v", applied, err)
	}
	if index.cached.Load() != newerCache {
		t.Fatal("a write acknowledgement rewound a later sample's cache")
	}
	snapshot, writer, stats = read()
	if stats.CompactGuardReuseRebasedRows != 0 || stats.CompactGuardReuseMissRows != 2 || stats.CanonicalRequests == 0 {
		t.Fatalf("later sample must refresh bases after skipped rebase: %+v", stats)
	}
	beforeLoss := index.cached.Load()
	backend.losePageACK = true
	if _, applied, err := commit(writer, snapshot, "three", -1); applied || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost acknowledgement: %t %v", applied, err)
	}
	if index.cached.Load() != beforeLoss {
		t.Fatal("an unknown write outcome rebased the cache")
	}
}
