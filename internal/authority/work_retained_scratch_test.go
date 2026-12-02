package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestRetainedStampedScratchFencesBorrowAndClearsOnChange(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor, _ := rosterStampFixture(t)
	index.EnableShardedColdRoster()
	mover := createMover(t, store, actor, 2)
	cold := createRosterCacheRow(t, store, actor, "cold")
	for range 1024 {
		createRosterCacheRow(t, store, actor, "background")
	}
	member, err := store.Member(ctx, actor.Node)
	if err != nil {
		t.Fatal(err)
	}
	var scratch WorkTickScratch
	scratch.EnableStampedColdReuse()
	read := func() (WorkSnapshot, WorkTickSampleStats) {
		t.Helper()
		work, proof, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
		if err != nil || proof == nil {
			t.Fatalf("sample: %v", err)
		}
		return work, stats
	}
	read()
	read()
	warm, _ := read()
	if warm.StampedColdLayout() == nil || warm.Records[0].Authority.Entity != mover.Authority.Entity ||
		warm.Records[1].Authority.Entity != cold.Authority.Entity {
		t.Fatal("fixture did not establish one exact moving row")
	}
	warm.Records[0].Timers = []Timer{{ID: "transient hot reference"}}
	if !scratch.RetainPublishedColdRows(warm) || !reflect.DeepEqual(warm.Records[0], Record{}) ||
		warm.Records[1].Authority.Entity != cold.Authority.Entity || scratch.RetainPublishedColdRows(warm) {
		t.Fatal("handoff did not release hot references or invalidate its generation")
	}
	same, stats := read()
	if stats.StampedColdScratchRowsReused != 1025 || same.StampedColdLayout() != warm.StampedColdLayout() ||
		same.Records[0].Authority.Entity != mover.Authority.Entity || len(same.Records[0].Timers) != 0 ||
		scratch.RetainPublishedColdRows(warm) {
		t.Fatalf("fresh same-layout sample did not reborrow exactly once: %+v", stats)
	}

	// A caller that modifies a borrowed cold slot and does not hand back a
	// clean publication must receive fresh values on the very next sample.
	same.Records[1].State.Position.X = -100
	same.Records[1].State.Components = map[string]entity.Component{"private": {Data: []byte("borrower-owned")}}
	clean, stats := read()
	if stats.StampedColdScratchRowsReused != 0 || clean.Records[1].State.Position != cold.State.Position ||
		clean.Records[1].State.Components != nil {
		t.Fatal("an unmarked borrowed mutation survived scratch resampling")
	}
	if !scratch.RetainPublishedColdRows(clean) {
		t.Fatal("could not hand back the clean sample")
	}
	arrived := createRosterCacheRow(t, store, actor, "new member of the roster")
	changedLayout, stats := read()
	if stats.StampedColdScratchRowsReused != 0 || len(changedLayout.Records) != len(clean.Records)+1 ||
		changedLayout.Records[len(changedLayout.Records)-1].Authority.Entity != arrived.Authority.Entity {
		t.Fatal("inventory change retained a stale slice or omitted an arrival")
	}
	read()
	read()
	last, _ := read()
	if !scratch.RetainPublishedColdRows(last) {
		t.Fatal("new layout was not eligible for a clean handoff")
	}

	// A control-key change suppresses scratch retention even if the
	// underlying immutable cold layout is safe to rematerialize.
	changedFence := last
	for _, key := range []string{store.memberKey(actor.Node), store.topologyKey()} {
		control, found, err := backend.Get(ctx, key)
		if err != nil || !found {
			t.Fatalf("read control fence: %v", err)
		}
		if ok, err := backend.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: control.Data}}); err != nil || !ok {
			t.Fatalf("advance control fence: %v", err)
		}
		changedFence, stats = read()
		if changedFence.StampedColdLayout() != last.StampedColdLayout() || stats.StampedColdScratchRowsReused != 0 ||
			!scratch.RetainPublishedColdRows(changedFence) {
			t.Fatal("control key change did not force fresh scalar materialization")
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := index.ListForCompactMotionWorkerTickInto(canceled, member, true, &scratch); !errors.Is(err, context.Canceled) ||
		scratch.retainedCold != nil || len(scratch.records) != 0 || !reflect.DeepEqual(changedFence.Records[1], Record{}) {
		t.Fatalf("early canceled read carried the previously retained slots: %v", err)
	}
	fresh, stats := read()
	if stats.StampedColdScratchRowsReused != 0 || !scratch.RetainPublishedColdRows(fresh) {
		t.Fatal("canceled request did not force a fresh borrow or prevented rewarming")
	}
	foreign := authoritykv.IdentifiedSnapshot{Revision: fresh.Revision, ClusterID: testStickyCluster + 1}
	backend.exactOverride = &foreign
	if _, _, _, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch); !errors.Is(err, authoritykv.ErrClusterChanged) ||
		scratch.retainedCold != nil || len(scratch.records) != 0 || !reflect.DeepEqual(fresh.Records[1], Record{}) {
		t.Fatalf("foreign cluster retained the borrowed slots: %v", err)
	}
}

func BenchmarkRetainedStampedWorkSample125k(b *testing.B) {
	const population, moving = 125_000, 1_250
	ctx := context.Background()
	backend := &fixedRosterBenchBackend{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, "retained-inventory-bench", stickyBoundaryShape(), nil)
	if err != nil {
		b.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndexWithCacheRows(ctx, mesh.MaxWorkCacheRows)
	if err != nil {
		b.Fatal(err)
	}
	index.EnableShardedColdRoster()
	member := testMember("one", "west", "bench-west")
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	for i := range population {
		spec := entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 2},
			Components: map[string]entity.Component{"public": {Data: []byte("fixed work"), Public: true}}}
		if i < moving {
			spec.Velocity.X = 1
		}
		if _, err := store.Create(ctx, memberIdentity(member), spec); err != nil {
			b.Fatal(err)
		}
	}
	_, backend.revision, err = backend.Memory.ListRevision(ctx, "")
	if err != nil {
		b.Fatal(err)
	}
	for _, name := range []string{"rematerialize", "retained"} {
		b.Run(name, func(b *testing.B) {
			var scratch WorkTickScratch
			scratch.EnableStampedColdReuse()
			defer scratch.Reset()
			reused := 0
			if name == "retained" {
				reused = population - moving
			}
			handoff := func(work WorkSnapshot) {
				if name == "rematerialize" {
					scratch.Reset()
				} else if !scratch.RetainPublishedColdRows(work) {
					b.Fatal("the proved sample could not retain its scalar rows")
				}
			}
			var warm WorkSnapshot
			for range 4 {
				warm, _, _, err = index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
				if err != nil {
					b.Fatal(err)
				}
			}
			if warm.StampedColdLayout() == nil {
				b.Fatal("did not warm the complete immutable layout")
			}
			handoff(warm)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				work, _, stats, err := index.ListForCompactMotionWorkerTickInto(ctx, member, true, &scratch)
				if err != nil || len(work.Records) != population || stats.MarkerRosterStampProofs != 1 ||
					stats.StampedColdRowsReused != population-moving || stats.StampedColdScratchRowsReused != reused ||
					work.Records[moving-1].State.Velocity.X != 1 || work.Records[moving].State.Position.X != 2 {
					b.Fatalf("sample changed during measurement: %+v err=%v", stats, err)
				}
				handoff(work)
			}
		})
	}
}
