package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestCompactStandbyMaterializesScopedMotionDuringTakeover(t *testing.T) {
	ctx := context.Background()
	raw := &leasedStandbyTestKV{
		handoffKV: &handoffKV{Memory: authoritykv.NewMemory()},
		keys:      make(map[string]bool),
	}
	const namespace = "compact-standby-takeover"
	layout := stickyBoundaryShape()
	standbys := []mesh.Standby{{Node: "spare", Cell: "west"}}
	store, err := OpenStickyMotionPageTopologyWithStandbys(ctx, raw, namespace, layout, standbys)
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
	row := addTimer(t, store, actor, createMover(t, store, actor, 9.5))
	writer, rows := motionRows(t, store, actor)
	written, err := writer.Commit(ctx, rows, row.Timers[0].At.Add(-time.Minute), time.Second)
	if err != nil || len(written) != 1 || written[0].State.Position.X != 10.5 {
		t.Fatalf("stage compact position across geometry: %+v %v", written, err)
	}
	last := written[0]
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
	if _, err := inspect.Commit(ctx, actor, last, Update{State: last.State, Timers: last.Timers}); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale source write: %v", err)
	}
	restarted, err := OpenStickyMotionPageTopologyWithStandbys(ctx, raw, namespace, layout, standbys)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := restarted.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare))
	if err != nil || !reflect.DeepEqual(replayed, published) {
		t.Fatalf("takeover replay: %+v %v", replayed, err)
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
