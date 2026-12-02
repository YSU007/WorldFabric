package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestWorkTickScratchClearsReferencesAndBoundsCapacity(t *testing.T) {
	var scratch WorkTickScratch
	first := scratch.sampleRecords(4, baseWorkTickScratchRows)
	first[3] = Record{
		State:  entity.Snapshot{Spec: entity.Spec{Components: map[string]entity.Component{"name": {Data: []byte("component")}}}},
		Timers: []Timer{{ID: "timer"}}, Migration: &Migration{}, tickBase: &tickBase{},
	}
	second := scratch.sampleRecords(2, baseWorkTickScratchRows) // A discarded prelock sample is replaced in the same Tick.
	if &first[0] != &second[0] || len(second) != cap(second) || !reflect.DeepEqual(first[3], Record{}) {
		t.Fatal("smaller sample discarded the array, exposed spare slots, or retained the old tail")
	}
	second[0].State.Components = map[string]entity.Component{"name": {Data: []byte("reused")}}
	scratch.Reset()
	if len(scratch.records) != 0 || cap(scratch.records) != 4 || !reflect.DeepEqual(second[0], Record{}) {
		t.Fatal("Reset did not discard the used references")
	}
	oversized := scratch.sampleRecords(baseWorkTickScratchRows+1, baseWorkTickScratchRows)
	if len(oversized) != baseWorkTickScratchRows+1 || len(scratch.records) != 0 || cap(scratch.records) != 4 {
		t.Fatal("oversized samples must keep the full result without growing retained storage")
	}
	if sample := scratch.sampleRecords(0, baseWorkTickScratchRows); sample == nil || len(sample) != 0 {
		t.Fatalf("unexpected empty sample: %+v", sample)
	}
}

func TestWorkTickScratchReusesExpandedRowsOnlyWithinLimit(t *testing.T) {
	var scratch WorkTickScratch
	const limit = mesh.MaxWorkCacheRows
	first := scratch.sampleRecords(baseWorkTickScratchRows+1, limit)
	if cap(scratch.records) != len(first) || len(first) != cap(first) {
		t.Fatal("expanded scratch did not borrow the requested sample")
	}
	second := scratch.sampleRecords(len(first), limit)
	if &first[0] != &second[0] {
		t.Fatal("warm expanded scratch reallocated its records")
	}
	full := scratch.sampleRecords(limit, limit)
	overflow := scratch.sampleRecords(limit+1, limit)
	if len(full) != limit || len(overflow) != limit+1 || cap(scratch.records) != limit || len(scratch.records) != 0 {
		t.Fatal("expanded scratch retained an oversized allocation or lost rows")
	}
	_ = scratch.sampleRecords(1, baseWorkTickScratchRows)
	if cap(scratch.records) > baseWorkTickScratchRows {
		t.Fatal("scratch carried its expanded allocation into the smaller limit")
	}
}

func TestWorkTickScratchMissingBaseIsStillAnError(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor, _ := rosterStampFixture(t)
	member := testMember(actor.Node, "west", actor.Incarnation)
	mover := createMover(t, store, actor, 2)
	var scratch WorkTickScratch
	records, _, _, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
	if err != nil || len(records.Records) != 1 || records.Records[0].tickBase == nil {
		t.Fatalf("missing initial moving record: %+v %v", records, err)
	}
	// Corrupt a scoped candidate deliberately, like an absent canonical row at
	// a retained marker. A different guard rules out the successful warm proof.
	address := store.motionPages.physicalRecordKey(store.recordKey(mover.Authority.Entity))
	guard := store.motionPages.baseGuardKey(actor.Node, mover.Authority.Entity)
	if applied, err := backend.Memory.Transact(ctx, nil,
		[]authoritykv.Write{{Key: address, Delete: true}, {Key: guard, Data: []byte{1}}}); err != nil || !applied {
		t.Fatalf("delete test base: %t %v", applied, err)
	}
	invalid, _, _, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
	if !errors.Is(err, ErrWorkIndexSchema) || len(invalid.Records) != 0 {
		t.Fatalf("missing base leaked a prior borrowed row: %+v err=%v", invalid, err)
	}
	scratch.Reset()
	if !reflect.DeepEqual(records.Records[0], Record{}) {
		t.Fatal("failed sampling retained prior record references")
	}
}

func TestNativeWorkTickScratchThreeVoters(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three native etcd voting members")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	endpoints := startNativeColdGuardVoters(t, ctx)
	kv, err := authoritykv.NewEtcd(endpoints, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, "native-tick-scratch", stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "scratch-native")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	cold := createRosterCacheRow(t, store, actor, "cold")
	mover := createMover(t, store, actor, 2)
	detached, _, _, err := index.ListForCompactMotionWorkerTick(ctx, member, true)
	if err != nil || len(detached.Records) != 2 {
		t.Fatalf("initial native inventory: %+v %v", detached, err)
	}
	var scratch WorkTickScratch
	for range 2 {
		borrowed, topology, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
		if err != nil || topology == nil || len(borrowed.Records) != 2 || stats.CanonicalRequests != 0 ||
			borrowed.Records[0].Authority != cold.Authority || borrowed.Records[0].State.Components != nil ||
			borrowed.Records[1].Authority != mover.Authority || &borrowed.Records[0] == &detached.Records[0] {
			t.Fatalf("warm native borrowed sample: %+v stats=%+v err=%v", borrowed, stats, err)
		}
		view, err := borrowed.PublicViewAt(0)
		if err != nil || string(view.Components["public"]) != "cold" {
			t.Fatalf("deferred public view: %+v %v", view, err)
		}
		borrowed.Records[1].State.Components["public"].Data[0] = 'x'
		scratch.Reset()
		if string(view.Components["public"]) != "cold" ||
			string(detached.Records[1].State.Components["public"].Data) != "position tag" ||
			detached.Records[0].Authority != cold.Authority {
			t.Fatal("borrowed resets or mutation reached an owned sample or a projected view")
		}
	}
}
