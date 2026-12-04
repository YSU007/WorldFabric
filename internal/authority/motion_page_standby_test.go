package authority

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestCompactStandbyMaterializesScopedMotionDuringTakeover(t *testing.T) {
	for name, open := range map[string]func(context.Context, authoritykv.Store, string, mesh.Topology, []mesh.Standby) (*Store, error){
		"wire-v1":                   OpenStickyMotionPageTopologyWithStandbys,
		"wire-v2-wide":              OpenStickyMotionPageGuardTopologyV2Wide,
		"wire-v2-wide-roster-stamp": OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp,
		"wire-v3-lossless":          OpenStickyMotionPageGuardTopologyWideWithLosslessPages,
	} {
		t.Run(name, func(t *testing.T) {
			testCompactStandbyMaterializesScopedMotionDuringTakeover(t, open)
		})
	}
}

func testCompactStandbyMaterializesScopedMotionDuringTakeover(t *testing.T,
	open func(context.Context, authoritykv.Store, string, mesh.Topology, []mesh.Standby) (*Store, error),
) {
	t.Helper()
	ctx := context.Background()
	raw := &leasedStandbyTestKV{
		handoffKV: &handoffKV{Memory: authoritykv.NewMemory()},
		keys:      make(map[string]bool),
	}
	const namespace = "compact-standby-takeover"
	layout := stickyBoundaryShape()
	standbys := []mesh.Standby{{Node: "spare", Cell: "west"}}
	store, err := open(ctx, raw, namespace, layout, standbys)
	if err != nil {
		t.Fatal(err)
	}
	marker, _, err := raw.Get(ctx, store.placementModeKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "primary")
	east := testMember("two", "east", "neighbor")
	spare := testMember("spare", "west", "replacement")
	for _, member := range []mesh.Member{west, east, spare} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	raw.keys[store.memberKey(spare.Node)] = true
	actor := memberIdentity(west)
	if _, err := store.RaiseEntityIDFloor(ctx, motionPageWidth); err != nil {
		t.Fatal(err)
	}
	row := addTimer(t, store, actor, createMover(t, store, actor, 9.5))
	expectedRows := 1
	if store.motionPages.losslessPages {
		createMover(t, store, actor, 9.5)
		expectedRows++
	}
	writer, rows := motionRows(t, store, actor)
	written, err := writer.Commit(ctx, rows, row.Timers[0].At.Add(-time.Minute), time.Second)
	if err != nil || len(written) != expectedRows || written[0].State.Position.X != 10.5 || written[0].Authority.Entity != row.Authority.Entity {
		t.Fatalf("stage compact position across geometry: %+v %v", written, err)
	}
	last := written[0]
	if store.motionPages.losslessPages {
		page, found, err := raw.Get(ctx, store.motionPages.pageKey(actor.Node, last.Authority.Entity))
		if err != nil || !found || len(page.Data) < 4 || binary.BigEndian.Uint32(page.Data) != experimentalMotionPageV3 {
			t.Fatalf("the standby test requires a persisted V3 page: %t %v", found, err)
		}
	}
	nativeBase := store.motionPages.physicalRecordKey(store.recordKey(last.Authority.Entity))
	value, found, err := raw.Get(ctx, nativeBase)
	if err != nil || !found || value.Revision >= last.Revision {
		t.Fatalf("latest state must depend on the origin page: %+v %v", value, err)
	}
	if err := store.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	if ok, err := raw.Memory.Transact(ctx, nil, []authoritykv.Write{{
		Key: store.leasedMemberKey(actor.Node), Data: []byte(actor.Incarnation),
	}}); !ok || err != nil {
		t.Fatalf("source lease evidence: %v %v", ok, err)
	}
	before, err := store.Topology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range before.Assignments {
		assignment := &before.Assignments[i]
		if assignment.Cell == spare.Cell {
			assignment.Node = spare.Node
		}
	}
	plan := mesh.TopologyPlan{ID: "activate-compact-spare", ExpectedVersion: before.Version, Assignments: before.Assignments}
	if err := store.prepareStandbyRecovery(ctx, plan, west.Node, memberIdentity(spare), nil); err != nil {
		t.Fatal(err)
	}
	progress, revision, err := store.readStandbyRecovery(ctx, store.kv.Get)
	if err != nil || progress.Scan != standbyScanTarget {
		t.Fatalf("initial standby scope: %+v %v", progress, err)
	}
	live, target, checks, err := store.standbyStepState(ctx, store.kv.Get, progress, revision, memberIdentity(spare))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.scanStandbyPage(ctx, live, target, &progress, checks, nil); err != nil {
		t.Fatal(err)
	}
	progress, revision, err = store.readStandbyRecovery(ctx, store.kv.Get)
	if err != nil || progress.Scan != standbyScanSource {
		t.Fatalf("source standby scope: %+v %v", progress, err)
	}
	live, target, checks, err = store.standbyStepState(ctx, store.kv.Get, progress, revision, memberIdentity(spare))
	if err != nil {
		t.Fatal(err)
	}
	proofs := make(map[string]motionRecordValue)
	sampled, more, err := store.standbyPage(ctx, progress, proofs, nil)
	if err != nil || more || len(proofs) != expectedRows || len(sampled) != expectedRows {
		t.Fatalf("sample standby source: %d proofs, %d rows, more=%t: %v", len(proofs), len(sampled), more, err)
	}
	motionKey := store.motionPages.pageKey(actor.Node, last.Authority.Entity)
	motion, found, err := raw.Get(ctx, motionKey)
	if err != nil || !found {
		t.Fatalf("find original motion page: %v %v", found, err)
	}
	if ok, err := raw.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: motionKey, Data: motion.Data}}); !ok || err != nil {
		t.Fatalf("advance page revision after the sample: %v %v", ok, err)
	}
	if _, err := store.stageStandbyPage(ctx, live, target, &progress, checks, sampled, more, proofs, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("a stale physical sample must reject the whole page: %v", err)
	}
	if _, currentRevision, err := store.readStandbyRecovery(ctx, store.kv.Get); err != nil || currentRevision != revision {
		t.Fatalf("a stale physical sample advanced standby progress: %d %v", currentRevision, err)
	}
	published, err := store.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare))
	if err != nil || published.Version != 2 || published.EffectiveGeometryVersion() != 1 || published.ChangeID != plan.ID {
		t.Fatalf("publish compact standby: %+v %v", published, err)
	}
	modeNow, _, err := raw.Get(ctx, store.placementModeKey())
	if err != nil || !reflect.DeepEqual(modeNow, marker) {
		t.Fatalf("takeover changed storage mode: %+v %v", modeNow, err)
	}
	inspect, err := OpenExistingMotionPageTopology(ctx, raw, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if inspect.motionPages.pageWidth != store.motionPages.pageWidth {
		t.Fatalf("reopened page width: %d", inspect.motionPages.pageWidth)
	}
	current, placement, err := inspect.GetActivePlacement(ctx, last.Authority.Entity)
	if err != nil || placement.Cell != east.Cell || current.Authority.Node != spare.Node ||
		current.Authority.Epoch != last.Authority.Epoch+1 || current.Fencing == last.Fencing ||
		!reflect.DeepEqual(current.State, last.State) || !reflect.DeepEqual(current.Timers, last.Timers) {
		t.Fatalf("takeover lost authority or overlay: %+v %+v %v", current, placement, err)
	}
	base, found, err := raw.Get(ctx, nativeBase)
	if err != nil || !found || base.Revision != current.Revision {
		t.Fatalf("takeover must materialize the full target base: %+v %v", base, err)
	}
	if store.stickyMotionRosterStamp {
		if !inspect.stickyMotionRosterStamp {
			t.Fatal("admin reopen lost the stamped placement mode")
		}
		assertRosterStamp(t, inspect, west.Node, current.Revision)
		assertRosterStamp(t, inspect, spare.Node, current.Revision)
	}
	if _, err := inspect.Commit(ctx, actor, last, Update{State: last.State, Timers: last.Timers}); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale source write: %v", err)
	}
	restarted, err := open(ctx, raw, namespace, layout, standbys)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := restarted.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare))
	if err != nil || !reflect.DeepEqual(replayed, published) {
		t.Fatalf("takeover replay: %+v %v", replayed, err)
	}
}

func TestCompactStandbySplitRetainsMigrationEvidence(t *testing.T) {
	ctx := context.Background()
	raw := &leasedStandbyTestKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}, keys: make(map[string]bool)}
	spare := testMember("spare", "west", "replacement")
	store, err := OpenStickyMotionPageGuardTopologyV2Wide(ctx, raw, "compact-standby-split", stickyBoundaryShape(),
		[]mesh.Standby{{Node: spare.Node, Cell: spare.Cell}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "primary"), testMember("two", "east", "neighbor")
	for _, member := range []mesh.Member{west, east, spare} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	raw.keys[store.memberKey(spare.Node)] = true
	source, target := memberIdentity(west), memberIdentity(east)
	row := createAt(t, store, source, 8)
	move := Migration{ID: OffloadMigrationID("ready-target-lost"), Target: target,
		TargetCell: east.Cell, GeometryVersion: 1, Destination: row.State}
	if _, err := store.Begin(ctx, source, row, move); err != nil {
		t.Fatal(err)
	}
	advance(t, store, source, row.Authority.Entity, move.ID, Frozen)
	advance(t, store, source, row.Authority.Entity, move.ID, Transferring)
	advance(t, store, target, row.Authority.Entity, move.ID, TargetReady)
	large, err := store.Create(ctx, source, largeStandbySpec())
	if err != nil {
		t.Fatal(err)
	}
	for _, actor := range []mesh.Identity{source, target} {
		if err := store.Detach(ctx, actor); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := raw.Memory.Transact(ctx, nil, []authoritykv.Write{{
		Key: store.leasedMemberKey(source.Node), Data: []byte(source.Incarnation),
	}}); !ok || err != nil {
		t.Fatalf("source lease evidence: %t %v", ok, err)
	}
	plan := mesh.TopologyPlan{ID: "split-takeover", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	if _, err := store.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare)); err != nil {
		t.Fatal(err)
	}
	id := row.Authority.Entity
	saved := storedRecord(t, store, id)
	if saved.Authority.Node != spare.Node || saved.Authority.Epoch != row.Authority.Epoch+1 ||
		saved.Revision >= storedRecord(t, store, large.Authority.Entity).Revision {
		t.Fatalf("two source records should commit in separate pages: %+v", saved.Authority)
	}
	outcome := wantMigrationEvidence(t, store, HandoffRef{Entity: id, ID: move.ID}, Aborted, MigrationEvidenceTerminal)
	if outcome.Revision != saved.Revision {
		t.Fatalf("abort evidence and recovered record are not atomic: %d vs %d", outcome.Revision, saved.Revision)
	}
	if _, err := store.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare)); err != nil {
		t.Fatalf("replay standby: %v", err)
	}
	if committed, aborted := store.HandoffOutcomeCounts(); committed != 0 || aborted != 1 {
		t.Fatalf("standby abort and its replay counted incorrectly: %d %d", committed, aborted)
	}
	if _, live, err := raw.Get(ctx, store.workKey(east.Node, id)); live || err != nil {
		t.Fatalf("abort retained the migration target marker: %t %v", live, err)
	}
	if marker, found, err := raw.Get(ctx, store.workKey(spare.Node, id)); !found || err != nil || marker.Revision != saved.Revision {
		t.Fatalf("standby work marker and recovered record are not atomic: %+v %t %v", marker, found, err)
	}
}

func TestCompactStandbyDescriptorRejectsFormatAndRosterChanges(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	layout := stickyBoundaryShape()
	const namespace = "compact-standby-mode"
	standbys := []mesh.Standby{{Node: "spare", Cell: "west"}}
	if _, err := OpenExistingMotionPageTopology(ctx, backend, namespace); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("inspect created a missing namespace: %v", err)
	}
	rows, err := backend.List(ctx, "authority/")
	if err != nil || len(rows) != 0 {
		t.Fatalf("inspection wrote state: %+v %v", rows, err)
	}
	store, err := OpenStickyMotionPageTopologyWithStandbys(ctx, backend, namespace, layout, standbys)
	if err != nil {
		t.Fatal(err)
	}
	for _, open := range []func() error{
		func() error {
			_, err := OpenStickyMotionPageTopology(ctx, backend, namespace, layout)
			return err
		},
		func() error {
			_, err := OpenStickyTopologyWithStandbys(ctx, backend, namespace, layout, standbys)
			return err
		},
		func() error {
			_, err := OpenStickyMotionPageTopologyWithStandbys(ctx, backend, namespace, layout, []mesh.Standby{{Node: "different", Cell: "west"}})
			return err
		},
	} {
		if err := open(); !errors.Is(err, ErrPlacementMode) {
			t.Fatalf("accepted a different storage format or standby roster: %v", err)
		}
	}
	topo, err := store.Topology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	topo.Version, topo.ChangeID = 2, "injected-layout"
	for i := range topo.Assignments {
		if topo.Assignments[i].Cell == foundation.CellID("west") {
			topo.Assignments[i].Node = "unregistered"
		}
	}
	if _, err := store.topologyWrite(topo); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("accepted an assignment outside the cohort: %v", err)
	}
}

func TestWideMotionPagePlacementModeIsExclusive(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	layout := stickyBoundaryShape()
	for _, tc := range []struct {
		namespace string
		standbys  []mesh.Standby
	}{
		{namespace: "fixed"},
		{namespace: "standby", standbys: []mesh.Standby{{Node: "spare", Cell: "west"}}},
	} {
		t.Run(tc.namespace, func(t *testing.T) {
			legacy := func(namespace string) (*Store, error) {
				if len(tc.standbys) == 0 {
					return OpenStickyMotionPageGuardTopologyV2(ctx, backend, namespace, layout)
				}
				return OpenStickyMotionPageGuardTopologyV2WithStandbys(ctx, backend, namespace, layout, tc.standbys)
			}
			openWide := func(namespace string) (*Store, error) {
				return OpenStickyMotionPageGuardTopologyV2Wide(ctx, backend, namespace, layout, tc.standbys)
			}
			wideName, legacyName := "wide-"+tc.namespace, "legacy-"+tc.namespace
			wide, err := openWide(wideName)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := legacy(legacyName); err != nil {
				t.Fatal(err)
			}
			if _, err := legacy(wideName); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("legacy opener admitted a wide namespace: %v", err)
			}
			if _, err := openWide(legacyName); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("wide opener admitted a legacy namespace: %v", err)
			}
			inspected, err := OpenExistingMotionPageTopology(ctx, backend, wideName)
			if err != nil {
				t.Fatal(err)
			}
			if inspected.motionPages.pageWidth != WideMotionPageWidth ||
				inspected.motionPages.pagePrefix != wide.prefix+"motion-pages/v2-512/" ||
				inspected.motionPages.baseGuardPrefix != wide.prefix+"motion-base-guards/v2-512/" {
				t.Fatal("inspection selected incorrect physical layout")
			}
			if _, err := openWide(wideName); err != nil {
				t.Fatalf("wide namespace won't reopen after legacy rejection: %v", err)
			}
		})
	}
}
