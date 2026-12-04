package authority

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStickyPlacementFencesCoupledWriterAndOldIncarnation(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	reader, err := New(backend, "sticky-test")
	if err != nil {
		t.Fatal(err)
	}
	shape := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	store, err := OpenStickyTopology(ctx, backend, "sticky-test", shape)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.EnsureTopology(ctx, shape.Bounds, shape.Assignments); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("coupled startup admitted: %v", err)
	}
	west, east := testMember("one", "west", "first"), testMember("two", "east", "first")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	westID, eastID := memberIdentity(west), memberIdentity(east)
	initial := createAt(t, store, westID, 9)
	if _, err := store.Create(ctx, westID, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 10}}); !errors.Is(err, ErrFenced) {
		t.Fatalf("west accepted an initial east position: %v", err)
	}
	next, err := store.Commit(ctx, westID, initial, Update{State: moving(initial.State, 10)})
	if err != nil || next.Authority != initial.Authority || next.Fencing != initial.Fencing {
		t.Fatalf("sticky position update = %+v, %v", next, err)
	}
	id := next.Authority.Entity
	observed, placement, err := reader.GetActivePlacement(ctx, id)
	if err != nil || observed.Authority != initial.Authority || placement.Cell != "east" || placement.GeometryVersion != 1 {
		t.Fatalf("read across the seam = %+v, %+v, %v", observed.Authority, placement, err)
	}
	if _, err := store.Commit(ctx, eastID, next, Update{State: moving(next.State, 11)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("spatial worker mutated foreign authority: %v", err)
	}
	if _, err := store.Commit(ctx, westID, next, Update{State: moving(next.State, 20)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("authority wrote outside the world: %v", err)
	}
	reopened, err := OpenStickyTopology(ctx, backend, "sticky-test", shape)
	if err != nil {
		t.Fatal(err)
	}
	west.Incarnation = "second"
	if err := reopened.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	recovered, err := reopened.Recover(ctx, memberIdentity(west), id)
	if err != nil || recovered.Authority.Epoch != next.Authority.Epoch+1 || recovered.Fencing == next.Fencing ||
		recovered.State.Position != next.State.Position {
		t.Fatalf("recover outside authority geometry = %+v, %v", recovered, err)
	}
	if _, err := store.Commit(ctx, westID, next, Update{State: moving(next.State, 11)}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old incarnation mutated the recovered row: %v", err)
	}
	if _, err := reader.Commit(ctx, memberIdentity(west), recovered, Update{State: moving(recovered.State, 11)}); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("coupled writer mutated the recovered row: %v", err)
	}
}

func TestStickyTopologyReconcilesLostBootstrapAndRejectsLayoutChanges(t *testing.T) {
	ctx := context.Background()
	backend := &stickyBootstrapLoss{Memory: authoritykv.NewMemory()}
	shape := mesh.Topology{Bounds: topologyBounds, Assignments: topologyAssignments(10, "one")}
	store, err := OpenStickyTopology(ctx, backend, "sticky-layout", shape)
	if err != nil || !backend.lost {
		t.Fatalf("bootstrap with lost reply: %v, lost=%t", err, backend.lost)
	}
	if creation := store.TakeInitialTopologyCommit(); creation != nil {
		t.Fatalf("unknown result attributed World creation to this worker: %+v", creation)
	}
	value, exists, err := backend.Memory.Get(ctx, store.topologyKey())
	if err != nil || !exists {
		t.Fatalf("missing fixed topology: %v", err)
	}
	var legacy struct{ Version uint64 }
	if err := json.Unmarshal(value.Data, &legacy); err != nil || legacy.Version != 0 {
		t.Fatalf("storage exposed a legacy topology version: %+v, %v", legacy, err)
	}
	changed := topologyAssignments(12, "one")
	for _, staged := range []bool{false, true} {
		plan := mesh.TopologyPlan{ID: "change-boundary", ExpectedVersion: 1, Assignments: changed, Staged: staged}
		if _, err := store.ApplyTopology(ctx, plan); !errors.Is(err, ErrStickyFixedLayout) {
			t.Fatalf("geometry change admitted, staged=%t: %v", staged, err)
		}
	}
	shape.Assignments = changed
	if _, err := OpenStickyTopology(ctx, backend, "sticky-layout", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("different bootstrap geometry admitted: %v", err)
	}
	coupled, err := New(backend, "existing-layout")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coupled.EnsureTopology(ctx, shape.Bounds, shape.Assignments); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopology(ctx, backend, "existing-layout", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("converted an existing coupled world: %v", err)
	}
	preTopology, err := New(backend, "only-members")
	if err != nil {
		t.Fatal(err)
	}
	if err := preTopology.Attach(ctx, testMember("one", "west", "previous")); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyTopology(ctx, backend, "only-members", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("activated a legacy namespace with member keys: %v", err)
	}
}

type stickyBootstrapLoss struct {
	*authoritykv.Memory
	lost bool
}

func (k *stickyBootstrapLoss) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	ok, _, err := k.TransactRevision(ctx, checks, writes)
	return ok, err
}

func (k *stickyBootstrapLoss) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := k.Memory.TransactRevision(ctx, checks, writes)
	if err == nil && ok && !k.lost {
		k.lost = true
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}
