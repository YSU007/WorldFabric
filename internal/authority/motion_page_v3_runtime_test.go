package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestLosslessMotionPagePlacementMode(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	layout := stickyBoundaryShape()
	for _, test := range []struct {
		name     string
		mode     string
		standbys []mesh.Standby
	}{
		{name: "fixed", mode: stickyMotionPageGuardWideLosslessMode},
		{name: "standby", mode: stickyMotionPageGuardWideLosslessStandbyMode, standbys: []mesh.Standby{{Node: "spare", Cell: "west"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			openOld := func(namespace string) (*Store, error) {
				return OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts(ctx, backend, namespace, layout, test.standbys)
			}
			openNew := func(namespace string) (*Store, error) {
				return OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, backend, namespace, layout, test.standbys)
			}
			old, err := openOld("v2-" + test.name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := openNew("v2-" + test.name); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("V3 adopted an existing V2 namespace: %v", err)
			}
			name := "v3-" + test.name
			preBootstrap, err := New(backend, name)
			if err != nil {
				t.Fatal(err)
			}
			store, err := openNew(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := openOld(name); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("V2 accepted the V3 descriptor: %v", err)
			}
			member := testMember("one", "west", "old-writer")
			if err := preBootstrap.Attach(ctx, member); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("an unpinned writer joined the V3 namespace: %v", err)
			}
			pages := store.motionPages
			if !pages.wireV2 || !pages.losslessPages || pages.pageWidth != WideMotionPageWidth ||
				pages.pagePrefix[len(store.prefix):] == old.motionPages.pagePrefix[len(old.prefix):] ||
				pages.baseGuardPrefix[len(store.prefix):] == old.motionPages.baseGuardPrefix[len(old.prefix):] {
				t.Fatalf("wrong physical V3 format or overlapping key families: %+v", pages)
			}
			marker, found, err := backend.Get(ctx, store.placementModeKey())
			var descriptor struct{ Mode string }
			if err != nil || !found || json.Unmarshal(marker.Data, &descriptor) != nil || descriptor.Mode != test.mode {
				t.Fatalf("wrong persisted V3 descriptor: %+v %v", descriptor, err)
			}
			reopened, err := OpenExistingMotionPageTopology(ctx, backend, name)
			if err != nil || !reopened.motionPages.losslessPages || !reopened.compactVelocityReceipts ||
				!reopened.stickyMotionRosterStamp || reopened.hasStickyMotionPageStandby() != (len(test.standbys) != 0) {
				t.Fatalf("failed to reopen the pinned V3 namespace: %v", err)
			}
		})
	}
}

func TestLosslessMotionPageAndSpatialDeadlineKeepSeparateNamespaces(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	topology := stickyBoundaryShape()
	spatial, err := New(backend, "slg-spatial")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := spatial.EnsureTopologyWithMotion(ctx, topology.Bounds, topology.Assignments, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := spatial.EnsureEventDeadlineWorkIndex(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, backend, "slg-spatial", topology, nil); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("lossless motion opened a spatial deadline namespace: %v", err)
	}
	if _, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, backend, "mmo-motion", topology, nil); err != nil {
		t.Fatal(err)
	}
	unpinned, err := New(backend, "mmo-motion")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unpinned.EnsureTopologyWithMotion(ctx, topology.Bounds, topology.Assignments, nil); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("the spatial Worker accepted the lossless motion namespace: %v", err)
	}
	if _, err := spatial.EnsureEventDeadlineWorkIndex(ctx, 0); err != nil {
		t.Fatalf("spatial deadline namespace no longer opens: %v", err)
	}
	if _, err := OpenExistingMotionPageTopology(ctx, backend, "mmo-motion"); err != nil {
		t.Fatalf("lossless motion namespace no longer opens: %v", err)
	}
}

func TestLosslessMotionPageGuardedReadRecoveryAndHandoff(t *testing.T) {
	ctx := context.Background()
	identified := &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}
	backend := &losslessRuntimeTestBackend{
		compactVelocityWitness: &compactVelocityWitness{compactVelocityBackend: identified},
		IdentifiedStore:        identified,
		prefix:                 identified,
	}
	store, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, backend, t.Name(), stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "v3-source"), testMember("two", "east", "v3-target")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(west), memberIdentity(east)
	first := createMover(t, store, source, 2)
	createMover(t, store, source, 3)
	if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
		t.Fatal(err)
	}
	secondCohort := createMover(t, store, source, 4)
	sample, _, _, err := index.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || len(sample.Records) != 3 {
		t.Fatalf("could not seed the guard-proved base cache: %v", err)
	}

	writer, err := store.PrepareMotion(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	rows := sample.Records
	backend.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision == 0 || err != nil {
			t.Fatalf("expected a committed V3 and fallback write: %t %d %v", applied, revision, err)
		}
		return true, revision, context.DeadlineExceeded
	}
	now := time.Now()
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); used || result != nil ||
		!errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("an unknown acknowledgement became retryable: %t %#v %v", used, result, err)
	}
	metrics := store.LosslessMotionPageMetrics()
	if metrics.V3Pages != 1 || metrics.V2FallbackPages != 1 || metrics.SavedBytes == 0 || metrics.EncodedBytes == 0 {
		t.Fatalf("expected both codecs to emit pages: %+v", metrics)
	}
	if result, used, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); used || result != nil || err != nil {
		t.Fatalf("a stale sample rewrote the acknowledged page: %t %#v %v", used, result, err)
	}
	cached, _, stats, err := index.ListForCompactMotionGuardReuse(ctx, source)
	if err != nil || stats.CompactGuardReuseRows != 3 || len(cached.Records) != 3 || cached.Records[0].State.Position.X != 3 {
		t.Fatalf("guard-proved bases lost or bypassed V3 overlays: rows=%+v stats=%+v %v", cached.Records, stats, err)
	}
	reopened, err := OpenExistingMotionPageTopology(ctx, backend, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	current, err := reopened.Get(ctx, first.Authority.Entity)
	if err != nil || current.State.Position.X != 3 || current.State.Version != first.State.Version+1 || current.Fencing != first.Fencing {
		t.Fatalf("exact motion page recovery: %+v %v", current, err)
	}
	latest, err := reopened.List(ctx)
	if err != nil || len(latest) != 3 || !reflect.DeepEqual(latest[0], current) ||
		latest[2].Authority.Entity != secondCohort.Authority.Entity || latest[2].State.Position.X != 5 {
		t.Fatalf("bounded snapshot lost V3 or V2 projection: %+v %v", latest, err)
	}
	values, more, err := authoritykv.ReadPage(ctx, reopened.kv, reopened.motionPages.recordPrefix, "", 1)
	if err != nil || !more || len(values) != 1 {
		t.Fatalf("bounded record page failed: %+v %t %v", values, more, err)
	}
	checkpoint, err := decodeRecord(values[0])
	if err != nil || !reflect.DeepEqual(checkpoint, current) {
		t.Fatalf("bounded snapshot cursor lost the overlay: %+v %v", checkpoint, err)
	}
	rawPage, found, err := backend.Get(ctx, store.motionPages.pageKey(source.Node, first.Authority.Entity))
	if err != nil || !found || len(rawPage.Data) < 4 || binary.BigEndian.Uint32(rawPage.Data) != experimentalMotionPageV3 {
		t.Fatalf("the source physical page did not persist V3: %t %v", found, err)
	}
	request := Migration{ID: OffloadMigrationID("v3-handoff"), Target: target, TargetCell: east.Cell,
		GeometryVersion: 1, Destination: current.State}
	if _, err := reopened.Begin(ctx, source, current, request); err != nil {
		t.Fatal(err)
	}
	id := current.Authority.Entity
	advance(t, reopened, source, id, request.ID, Frozen)
	advance(t, reopened, source, id, request.ID, Transferring)
	advance(t, reopened, target, id, request.ID, TargetReady)
	advance(t, reopened, source, id, request.ID, Committing)
	moved := advance(t, reopened, target, id, request.ID, Committed)
	if moved.Authority.Epoch != current.Authority.Epoch+1 || moved.Authority.Node != target.Node ||
		moved.Fencing == current.Fencing || !reflect.DeepEqual(moved.State, current.State) {
		t.Fatalf("explicit handoff lost acknowledged state or fencing: %+v", moved)
	}
	for _, actor := range []mesh.Identity{source, target} {
		key := reopened.motionPages.baseGuardKey(actor.Node, id)
		guard, found, err := backend.Get(ctx, key)
		if err != nil || !found || guard.Revision != moved.Revision {
			t.Fatalf("handoff failed to fence guard %s: %t %+v %v", key, found, guard, err)
		}
	}
	if _, err := store.Commit(ctx, source, current, Update{State: current.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("the source kept write authority after offload: %v", err)
	}
}

type losslessRuntimeTestBackend struct {
	*compactVelocityWitness
	authoritykv.IdentifiedStore
	prefix authoritykv.PrefixChangesStore
}

func (b *losslessRuntimeTestBackend) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	return b.prefix.ListPrefixChanges(ctx, prefix, after, limit, keys)
}
