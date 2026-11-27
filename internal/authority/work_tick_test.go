package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type recordedTickWorkReads struct {
	*authoritykv.Memory
	exact [][]string
	point int
}

func (kv *recordedTickWorkReads) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	kv.exact = append(kv.exact, slices.Clone(keys))
	return kv.Memory.GetMany(ctx, keys)
}

func (kv *recordedTickWorkReads) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	kv.point++
	return kv.Memory.Get(ctx, key)
}

func tickWorkFixture(t *testing.T, revisioned bool) (*Store, *WorkIndex, mesh.Identity, *recordedTickWorkReads) {
	t.Helper()
	ctx := context.Background()
	kv := &recordedTickWorkReads{Memory: authoritykv.NewMemory()}
	s, err := New(kv, "tick-work")
	if err != nil {
		t.Fatal(err)
	}
	openIndex := s.EnsureWorkIndex
	if revisioned {
		openIndex = s.EnsureRevisionedWorkIndex
	}
	index, err := openIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("worker", "cell", "boot")
	if err := s.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}}
	if _, err := s.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		t.Fatal(err)
	}
	return s, index, memberIdentity(member), kv
}

func seedTickWork(t *testing.T, s *Store, actor mesh.Identity, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		if _, err := s.Create(context.Background(), actor, entity.Spec{
			Kind: "moving", Position: foundation.Vec2{X: 1}, Velocity: foundation.Vec2{X: 1},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkTickTopologyReadsFencesWithLastCanonicalBatch(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv := tickWorkFixture(t, true)
	count := authoritykv.MaxReadBatch + 2
	seedTickWork(t, s, actor, count)
	kv.exact, kv.point = nil, 0
	work, proof, err := index.ListForTick(ctx, actor, true)
	if err != nil || proof == nil || len(work.Records) != count || len(kv.exact) != 2 || kv.point != 0 {
		t.Fatalf("unexpected work sample: %d rows, %d exact batches, %d point reads, proof present %t, err %v",
			len(work.Records), len(kv.exact), kv.point, proof != nil, err)
	}
	if len(kv.exact[0]) != authoritykv.MaxReadBatch ||
		!slices.Equal(kv.exact[1], []string{s.recordKey(work.Indexed[count-2]), s.recordKey(work.Indexed[count-1]), s.memberKey(actor.Node), s.topologyKey()}) {
		t.Fatalf("fences were not included in just the final batch: %v", kv.exact)
	}
	top, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil || top.Revision > work.Revision || writer.TopologyRevision() != top.Revision ||
		!writer.Accepts(work.Records[0], time.Now(), time.Second) {
		t.Fatalf("captured metadata did not initialize a motion writer: topology %+v, writer %v, err %v", top, writer, err)
	}
	if len(kv.exact) != 2 || kv.point != 0 {
		t.Fatalf("decoding the proof issued backend reads: %d exact, %d point", len(kv.exact), kv.point)
	}
}

func TestWorkTickTopologyFallsBackForLegacyAndWideBatches(t *testing.T) {
	for _, tc := range []struct {
		name       string
		revisioned bool
		count      int
	}{
		{name: "v1", count: 2},
		{name: "one available key", revisioned: true, count: authoritykv.MaxReadBatch - 1},
		{name: "full canonical batch", revisioned: true, count: authoritykv.MaxReadBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, index, actor, kv := tickWorkFixture(t, tc.revisioned)
			seedTickWork(t, s, actor, tc.count)
			kv.exact, kv.point = nil, 0
			work, proof, err := index.ListForTick(ctx, actor, true)
			if err != nil || proof != nil || len(work.Records) != tc.count || len(kv.exact) != 1 ||
				len(kv.exact[0]) != tc.count || kv.point != 0 {
				t.Fatalf("fallback sample: %d rows, %d exact batches, %d point reads, proof present %t, err %v",
					len(work.Records), len(kv.exact), kv.point, proof != nil, err)
			}
		})
	}
}

func TestWorkTickTopologyPreservesAbsentMember(t *testing.T) {
	ctx := context.Background()
	s, index, actor, kv := tickWorkFixture(t, true)
	seedTickWork(t, s, actor, 1)
	if err := s.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	kv.exact, kv.point = nil, 0
	work, proof, err := index.ListForTick(ctx, actor, true)
	if err != nil || proof == nil || len(work.Records) != 1 {
		t.Fatalf("absent member interfered with canonical decoding: %+v, %v, %v", work, proof, err)
	}
	if top, writer, err := proof.Topology(ctx, false); err != nil || writer != nil || top.Revision == 0 {
		t.Fatalf("non-motion topology read was blocked by the member: %+v, %v, %v", top, writer, err)
	}
	if _, writer, err := proof.Topology(ctx, true); writer != nil || !errors.Is(err, ErrFenced) || !errors.Is(err, ErrNoMember) {
		t.Fatalf("missing member did not fence motion: %v, %v", writer, err)
	}
	if len(kv.exact) != 1 || kv.point != 0 {
		t.Fatalf("missing captured member caused another backend read: %d exact, %d point", len(kv.exact), kv.point)
	}
}
