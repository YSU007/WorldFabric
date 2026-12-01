package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type chunkSimulationTestStore struct {
	*authoritykv.Memory
	beforeWrite func()
	lose        bool
	attempts    int
}

func (s *chunkSimulationTestStore) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	s.attempts++
	if s.beforeWrite != nil {
		before := s.beforeWrite
		s.beforeWrite = nil
		before()
	}
	applied, err := s.Memory.Transact(ctx, checks, writes)
	if applied && err == nil && s.lose {
		s.lose = false
		return false, authoritykv.ErrResultUnknown
	}
	return applied, err
}

func chunkSimulationFixture(t *testing.T) (*Store, *chunkSimulationTestStore, mesh.Config, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	backend := &chunkSimulationTestStore{Memory: authoritykv.NewMemory()}
	config := chunkConfig()
	config.Assignments = topologyAssignments(10, "one")
	store := newChunkStore(t, backend, config)
	if _, err := store.EnsureTopology(ctx, config.Bounds, config.Assignments); err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "west-1")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	return store, backend, config, memberIdentity(member)
}

func TestChunkSimulationRequiresWholeActiveUnfrozenCell(t *testing.T) {
	ctx := context.Background()
	store, backend, config, actor := chunkSimulationFixture(t)
	// The clipped bottom Chunk is [-5,-4) along Y. X=8..12 spans the
	// half-open boundary at 10 even though its first point lies in west.
	clipped := makeChunkID(config, 0, -2)
	split := makeChunkID(config, 2, -2)
	read, err := store.ReadChunkSimulation(ctx, config, actor, clipped)
	if err != nil || read.Binding.Cell != "west" || read.Version != 0 {
		t.Fatalf("partial world-edge chunk did not belong to west: %+v %v", read, err)
	}
	if _, err := store.ReadChunkSimulation(ctx, config, actor, split); !errors.Is(err, ErrChunkSimulationUnassigned) {
		t.Fatalf("crossing chunk acquired simulation authority: %v", err)
	}
	if _, err := store.ReadChunkSimulation(ctx, config, mesh.Identity{Node: actor.Node, Incarnation: "replaced"}, clipped); !errors.Is(err, ErrNoMember) {
		t.Fatalf("retired instance read a binding: %v", err)
	}
	live, err := store.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := store.geometryAdmission(live.Topology, &topologyAdmission{
		ChangeID: "freeze-west", FrozenCells: []foundation.CellID{"west"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{admission}); err != nil || !applied {
		t.Fatalf("install test admission: %t %v", applied, err)
	}
	if _, err := store.ReadChunkSimulation(ctx, config, actor, clipped); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen cell produced a read binding: %v", err)
	}
	req := mesh.ChunkSimulationWriteRequest{ID: clipped, Binding: read.Binding, Data: []byte("before freeze")}
	if _, err := store.WriteChunkSimulation(ctx, config, actor, req); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen cell accepted its previous binding: %v", err)
	}
	if row, found, err := backend.Get(ctx, store.chunkSimulationKey(clipped)); err != nil || found {
		t.Fatalf("rejected requests created a simulation record: %+v %v", row, err)
	}
}

func TestChunkSimulationCASFencesConcurrentTopologyAndMember(t *testing.T) {
	for _, changed := range []string{"topology", "member", "placement"} {
		t.Run(changed, func(t *testing.T) {
			ctx := context.Background()
			store, backend, config, actor := chunkSimulationFixture(t)
			id := makeChunkID(config, 0, 0)
			state, err := store.ReadChunkSimulation(ctx, config, actor, id)
			if err != nil {
				t.Fatal(err)
			}
			keys := map[string]string{"topology": store.topologyKey(), "member": store.memberKey(actor.Node), "placement": store.placementModeKey()}
			key := keys[changed]
			row, found, err := backend.Get(ctx, key)
			if err != nil || !found && changed != "placement" {
				t.Fatalf("fixture key missing: %q %v", key, err)
			}
			data := row.Data
			if changed == "placement" {
				data = []byte("replacement admission")
			}
			attempts := backend.attempts
			backend.beforeWrite = func() {
				if applied, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: data}}); err != nil || !applied {
					t.Fatalf("advance fence: %t %v", applied, err)
				}
			}
			req := mesh.ChunkSimulationWriteRequest{ID: id, Binding: state.Binding, Data: []byte("stale owner")}
			if _, err := store.WriteChunkSimulation(ctx, config, actor, req); !errors.Is(err, ErrFenced) ||
				backend.attempts != attempts+1 {
				t.Fatalf("CAS allowed changed %s fence or replayed with a new binding: %v", changed, err)
			}
			if _, found, err := backend.Get(ctx, store.chunkSimulationKey(id)); err != nil || found {
				t.Fatalf("rejected CAS changed a simulation key: found=%t %v", found, err)
			}
		})
	}
}

func TestChunkSimulationDoesNotRetryUnknownCreation(t *testing.T) {
	ctx := context.Background()
	store, backend, config, actor := chunkSimulationFixture(t)
	id := makeChunkID(config, 0, 0)
	state, err := store.ReadChunkSimulation(ctx, config, actor, id)
	if err != nil {
		t.Fatal(err)
	}
	attempts := backend.attempts
	backend.lose = true
	req := mesh.ChunkSimulationWriteRequest{ID: id, Binding: state.Binding, Data: []byte("committed while reply was lost")}
	if _, err := store.WriteChunkSimulation(ctx, config, actor, req); !errors.Is(err, authoritykv.ErrResultUnknown) || backend.attempts != attempts+1 {
		t.Fatalf("unknown result retried or became certain: %v", err)
	}
	restored := newChunkStore(t, backend, config)
	state, err = restored.ReadChunkSimulation(ctx, config, actor, id)
	if err != nil || state.Version != 1 || string(state.Data) != string(req.Data) {
		t.Fatalf("independent Store failed to reconcile the write: %+v %v", state, err)
	}
}

func TestChunkSimulationSupportsGuardedMotionNamespace(t *testing.T) {
	ctx := context.Background()
	config := chunkConfig()
	backend := authoritykv.NewMemory()
	store, err := OpenStickyMotionPageGuardTopologyV2(ctx, backend, Namespace(config.World, config.Space), stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "guarded-chunk-owner")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	id := makeChunkID(config, 0, 0)
	actor := memberIdentity(member)
	before, err := store.ReadChunkSimulation(ctx, config, actor, id)
	if err != nil {
		t.Fatal(err)
	}
	if version, err := store.WriteChunkSimulation(ctx, config, actor, mesh.ChunkSimulationWriteRequest{
		ID: id, Binding: before.Binding, Data: []byte("independent guarded world state"),
	}); err != nil || version != 1 {
		t.Fatalf("commit through the guarded namespace: version=%d %v", version, err)
	}
	reopened, err := OpenExistingMotionPageTopology(ctx, backend, Namespace(config.World, config.Space))
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.ReadChunkSimulation(ctx, config, actor, id)
	if err != nil || got.Version != 1 || got.Binding != before.Binding || string(got.Data) != "independent guarded world state" {
		t.Fatalf("reopened guarded namespace lost the simulation payload or exact binding: %+v %v", got, err)
	}
}
