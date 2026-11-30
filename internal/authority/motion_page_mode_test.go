package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStickyMotionPageWireV2NamespaceAndReadback(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	shape := stickyBoundaryShape()
	const namespace = "compact-guard-wire-two"
	store, err := OpenStickyMotionPageGuardTopologyV2(ctx, backend, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageGuardTopology(ctx, backend, namespace, shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("wire v1 guarded writer was admitted to wire v2: %v", err)
	}
	if _, err := OpenStickyMotionPageGuardTopology(ctx, backend, "compact-guard-wire-one", shape); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageGuardTopologyV2(ctx, backend, "compact-guard-wire-one", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("wire v2 writer changed an existing namespace: %v", err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "compact-wire-two")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	first := createMover(t, store, actor, 2)
	writer, records := guardedMotionSample(t, store, index, actor, 1)
	result, applied, err := writer.TryCommitPageGuarded(ctx, records, time.Now(), time.Second, nil)
	if err != nil || !applied || len(result) != 1 {
		t.Fatalf("v2 guarded commit: applied=%t rows=%d error=%v", applied, len(result), err)
	}
	page, found, err := backend.Get(ctx, store.motionPages.pageKey(actor.Node, first.Authority.Entity))
	if err != nil || !found || len(page.Data) < 4 || binary.BigEndian.Uint32(page.Data) != 2 {
		t.Fatalf("v2 wire page was not durably written: found=%t revision=%d error=%v", found, page.Revision, err)
	}
	control, err := OpenExistingMotionPageTopology(ctx, backend, namespace)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := control.Get(ctx, first.Authority.Entity)
	if err != nil || recovered.Authority != first.Authority || recovered.Fencing != first.Fencing ||
		recovered.Revision != page.Revision || recovered.State.Position != result[0].State.Position ||
		recovered.State.Version != result[0].State.Version || recovered.State.ViewVersion != result[0].State.ViewVersion {
		t.Fatalf("durable readback did not match the v2 commit: %+v %v", recovered, err)
	}
}

func TestStickyMotionPageBootstrapRecoversAndIsolatesLegacy(t *testing.T) {
	ctx := context.Background()
	backend := &stickyBootstrapLoss{Memory: authoritykv.NewMemory()}
	shape := stickyBoundaryShape()
	legacy, err := New(backend, "compact-motion")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageTopology(ctx, backend, "compact-motion", shape)
	if err != nil || !backend.lost {
		t.Fatalf("compact bootstrap lost response did not resolve: lost=%t err=%v", backend.lost, err)
	}
	if store.motionPages == nil || store.kv != store.motionPages || !store.stickyMotionPage ||
		store.stickyGeometry || store.stickyResize || store.stickyBalanceEnabled || store.stickyStandby != nil {
		t.Fatalf("store did not open fixed compact-record mode: %+v", store)
	}
	marker, found, err := backend.Get(ctx, store.placementModeKey())
	var descriptor struct {
		Mode string `json:"mode"`
	}
	if err != nil || !found || marker.Revision != store.placementWriteFence.Revision ||
		json.Unmarshal(marker.Data, &descriptor) != nil || descriptor.Mode != stickyMotionPageMode {
		t.Fatalf("unexpected compact writer descriptor: %+v %v", marker, err)
	}
	raw, found, err := backend.Get(ctx, store.topologyKey())
	var envelope struct {
		Version uint64
		Compact topologyRecord `json:"sticky_motion_page_topology"`
	}
	if err != nil || !found || raw.Revision != marker.Revision || json.Unmarshal(raw.Data, &envelope) != nil ||
		envelope.Version != 0 || !envelope.Compact.StickyOwnership || envelope.Compact.Version != 1 {
		t.Fatalf("compact layout and mode were not atomically published: %+v %+v %v", raw, envelope, err)
	}
	if _, err := legacy.Topology(ctx); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("generic topology consumer accepted compact writer mode: %v", err)
	}
	if _, err := OpenStickyTopology(ctx, backend, "compact-motion", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("fixed legacy sticky opener accepted compact writer mode: %v", err)
	}
	west := testMember("one", "west", "compact-owner")
	if err := legacy.Attach(ctx, west); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("generic writer attached in a compact namespace: %v", err)
	}
	if err := store.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	row := createAt(t, store, memberIdentity(west), 8)
	if _, found, err := backend.Get(ctx, store.recordKey(row.Authority.Entity)); err != nil || found {
		t.Fatalf("write exposed a stale canonical legacy key: %t %v", found, err)
	}
	physical, err := backend.List(ctx, store.prefix+"motion-records/v1/")
	if err != nil || len(physical) != 1 || physical[0].Revision != row.Revision {
		t.Fatalf("canonical entity is missing at its compact storage prefix: %+v %v", physical, err)
	}
	if _, err := legacy.Get(ctx, row.Authority.Entity); !errors.Is(err, ErrNotFound) {
		t.Fatalf("generic reader saw a compact authority record: %v", err)
	}
	reopened, err := OpenStickyMotionPageTopology(ctx, backend, "compact-motion", shape)
	if err != nil || reopened.placementWriteFence != store.placementWriteFence {
		t.Fatalf("compact namespace did not reopen on same descriptor: %+v %v", reopened, err)
	}
	current, where, err := reopened.GetActivePlacement(ctx, row.Authority.Entity)
	if err != nil || current.Authority != row.Authority || current.Fencing != row.Fencing ||
		current.Revision != row.Revision || where.Cell != "west" || where.TopologyRevision != marker.Revision {
		t.Fatalf("reopen did not restore canonical authority and placement: %+v %+v %v", current, where, err)
	}
	if _, err := reopened.ApplyStickyGeometry(ctx, stickyBoundaryPlan()); !errors.Is(err, ErrStickyFixedLayout) {
		t.Fatalf("geometry edit was admitted for compact fixed layout: %v", err)
	}
	changed := mesh.Topology{Bounds: shape.Bounds, Assignments: topologyAssignments(9, "one")}
	if _, err := OpenStickyMotionPageTopology(ctx, backend, "compact-motion", changed); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("compact namespace adopted a different initial shape: %v", err)
	}
}

func TestStickyMotionPageRejectsLegacyOrIncapableBackend(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	shape := stickyBoundaryShape()
	if _, err := OpenStickyTopology(ctx, backend, "fixed-before-compact", shape); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageTopology(ctx, backend, "fixed-before-compact", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("compact mode reopened legacy fixed layout: %v", err)
	}
	coupled, err := New(backend, "coupled-before-compact")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coupled.EnsureTopology(ctx, shape.Bounds, shape.Assignments); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageTopology(ctx, backend, "coupled-before-compact", shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("compact mode reopened coupled layout: %v", err)
	}
	unsupported := struct{ authoritykv.Store }{backend}
	if _, err := OpenStickyMotionPageTopology(ctx, unsupported, "unsupported-compact", shape); err == nil {
		t.Fatal("compact mode admitted a backend without scoped or revision operations")
	}
	raw, err := New(backend, "unsupported-compact")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := backend.List(ctx, raw.prefix)
	if err != nil || len(rows) != 0 {
		t.Fatalf("unsupported backend left a partial bootstrap: %+v %v", rows, err)
	}
}

func TestStickyMotionPageRejectsChangedOrMissingTopologyAtPinnedMode(t *testing.T) {
	ctx := context.Background()
	for _, deleted := range []bool{false, true} {
		backend := authoritykv.NewMemory()
		store, err := OpenStickyMotionPageTopology(ctx, backend, "compact-mode-moved-topology", stickyBoundaryShape())
		if err != nil {
			t.Fatal(err)
		}
		raw, found, err := backend.Get(ctx, store.topologyKey())
		if err != nil || !found {
			t.Fatalf("read original topology: %t %v", found, err)
		}
		write := authoritykv.Write{Key: raw.Key, Data: raw.Data, Delete: deleted}
		if deleted {
			write.Data = nil
		}
		if ok, err := backend.Transact(ctx, []authoritykv.Check{{Key: raw.Key, Revision: raw.Revision}}, []authoritykv.Write{write}); err != nil || !ok {
			t.Fatalf("change stored topology: %t %v", ok, err)
		}
		if _, err := store.Topology(ctx); !errors.Is(err, ErrPlacementMode) {
			t.Fatalf("pinned compact writer accepted replaced topology (deleted=%t): %v", deleted, err)
		}
	}
}
