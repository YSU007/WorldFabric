package meshnode

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestProjectionInventoryReusesBoundedExactMembership(t *testing.T) {
	var n Node
	const first = ^foundation.EntityID(0) - 8191
	for _, step := range []foundation.EntityID{8, 4, 1} {
		ids := make([]foundation.EntityID, 1024)
		for i := range ids {
			ids[i] = first + step*foundation.EntityID(i)
		}
		inventory := n.projectionInventory(ids)
		if inventory.bits == nil {
			t.Fatal("dense inventory did not use the bitmap")
		}
		for id := first - 1; id != 3; id++ {
			_, want := slices.BinarySearch(ids, id)
			if got := inventory.contains(id); got != want {
				t.Fatalf("membership for %d at step %d = %t, want %t", id, step, got, want)
			}
		}
	}
	ids := make([]foundation.EntityID, 1024)
	for i := range ids {
		ids[i] = 40 * foundation.EntityID(i)
	}
	inventory := n.projectionInventory(ids)
	if inventory.bits != nil || !inventory.contains(ids[len(ids)-1]) || inventory.contains(1) {
		t.Fatal("widely spaced IDs must use the exact sorted keyset")
	}
}

func TestSparseProjectionHandlesDenseScopedTick(t *testing.T) {
	for _, movers := range []int{1024, 1250, maxSparseProjectionRows - 1} {
		t.Run(fmt.Sprint(movers), func(t *testing.T) {
			n, template := projectionFixture(t)
			n.config.DurableSparseProjection = true
			template.State.Components = nil
			rows := make([]authority.Record, movers+2)
			indexed := make([]foundation.EntityID, movers)
			for i := range rows {
				id := foundation.EntityID(i + 1)
				rows[i] = template
				rows[i].Authority.Entity, rows[i].State.ID = id, id
				if i < movers {
					indexed[i] = id
				}
			}
			departing, later := rows[movers].Authority.Entity, rows[movers+1].Authority.Entity
			rows[movers+1].Revision = 3
			if err := n.install(rows...); err != nil {
				t.Fatal(err)
			}
			region := foundation.Bounds{Max: foundation.Vec2{X: 2, Y: 2}}
			baseline, err := n.feed.Frame(mesh.ReplicaRequest{Bounds: region})
			if err != nil {
				t.Fatal(err)
			}
			for i := range rows[:movers] {
				row := &rows[i]
				row.Revision, row.State.Version, row.State.ViewVersion, row.State.Position.X = 2, 2, 2, 1
			}
			n.projectionMu.Lock()
			handled, err := n.installSparseProjection(authority.WorkSnapshot{Records: rows[:movers], Indexed: indexed, Revision: 2}, tickPublicationRows{}, nil)
			n.projectionMu.Unlock()
			if err != nil || !handled {
				t.Fatalf("sparse publication declined %d movers and one departure: handled=%t err=%v", movers, handled, err)
			}
			projection := n.localReplicas(region)
			if len(projection) != movers+1 || projection[movers-1].View.Position.X != 1 ||
				projection[movers].View.ID != later || n.hasLocalReplica(departing) || n.known[later].revision != 3 || n.scopeRevision != 2 {
				t.Fatal("dense scoped publication lost updates, omissions or later arrivals")
			}
			delta, err := n.feed.Frame(mesh.ReplicaRequest{Bounds: region, Generation: baseline.Generation, After: baseline.Sequence})
			if err != nil || delta.Reset || delta.Sequence != baseline.Sequence+1 || len(delta.Changes) != movers+1 ||
				delta.Changes[movers].ID != departing || delta.Changes[movers].Replica != nil {
				t.Fatalf("dense scoped publication did not emit one ordered delta: sequence=%d changes=%d err=%v",
					delta.Sequence, len(delta.Changes), err)
			}
		})
	}
}

func TestSparseProjectionFencesHandoffAndStagesBeforePublication(t *testing.T) {
	n, template := projectionFixture(t)
	n.config.DurableSparseProjection = true
	row := func(id foundation.EntityID, revision int64) authority.Record {
		r := template
		r.Revision = revision
		r.Authority.Entity = id
		r.State.ID = id
		r.State.Position.X = float64(id)
		return r
	}
	first, departing, later, arriving := row(1, 1), row(2, 2), row(3, 9), row(4, 5)
	if err := n.install(later, departing, first); err != nil {
		t.Fatal(err)
	}
	region := foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 1}}
	baseline, err := n.feed.Frame(mesh.ReplicaRequest{Bounds: region})
	if err != nil {
		t.Fatal(err)
	}
	first.Revision, first.Authority.Epoch, first.State.Position.X = 4, 2, 6
	remote := departing
	remote.Revision = 5
	remote.Authority.Node = "successor"
	remote.Authority.Incarnation = "new-boot"
	remote.Authority.Epoch++
	arriving.Authority.Epoch++
	if err := n.installWork(authority.WorkSnapshot{
		Records: []authority.Record{first, remote, arriving}, Indexed: []foundation.EntityID{1, 2, 4}, Revision: 5,
	}); err != nil {
		t.Fatal(err)
	}
	views := n.projection.Load()
	visible := n.localReplicas(region)
	if len(visible) != 3 || visible[0].View.ID != 1 || visible[0].View.Position.X != 6 ||
		visible[0].Epoch != 2 || visible[1].View.ID != 3 || visible[2].View.ID != 4 ||
		n.hasLocalReplica(2) || !n.hasLocalReplica(4) {
		t.Fatalf("handoff or later activation lost from the ordered projection: %+v", visible)
	}
	request := mesh.ReplicaRequest{Bounds: region, Generation: baseline.Generation, After: baseline.Sequence}
	delta, err := n.feed.Frame(request)
	if err != nil || delta.Sequence != baseline.Sequence+1 || len(delta.Changes) != 3 ||
		delta.Changes[0].ID != 1 || delta.Changes[1].ID != 2 || delta.Changes[1].Replica != nil || delta.Changes[2].ID != 4 {
		t.Fatalf("handoff was not published in a single patch: %+v, %v", delta, err)
	}
	if err := n.install(departing); err != nil || n.projection.Load() != views {
		t.Fatalf("an older authority image resurrected the source replica: %v", err)
	}

	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 6, 2, 2, 8
	arriving.Revision, arriving.Authority.Epoch = 6, 1
	if err := n.installWork(authority.WorkSnapshot{
		Records: []authority.Record{first, arriving}, Indexed: []foundation.EntityID{1, 4}, Revision: 6,
	}); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("a patch containing an old epoch was admitted: %v", err)
	}
	after, err := n.feed.Frame(request)
	if err != nil || !reflect.DeepEqual(after, delta) || n.scopeRevision != 5 ||
		n.known[1].revision != 4 || n.projection.Load() != views {
		t.Fatalf("rejected patch advanced publication or the revision fence: %+v, %v", after, err)
	}
}

func TestSparseProjectionSharesColdPagesAndKeepsScopedRecovery(t *testing.T) {
	n, template := projectionFixture(t)
	n.config.DurableSparseProjection = true
	first := projectionSeed(template, 1, 1)
	departing := projectionSeed(template, 257, 2)
	cold := projectionSeed(template, 513, 3)
	later := projectionSeed(template, 769, 8)
	if err := n.install(first, departing, cold, later); err != nil {
		t.Fatal(err)
	}
	flat := n.projection.Load()
	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 4, 2, 2, 2
	if err := n.installWork(authority.WorkSnapshot{
		Records: []authority.Record{first}, Indexed: []foundation.EntityID{1, 257, 513}, Revision: 4,
	}); err != nil {
		t.Fatal(err)
	}
	previous := n.projection.Load()
	if len(flat.replicas) != 4 || flat.replicas[0].View.Position.X != 1 || len(previous.pages) != 4 {
		t.Fatal("first sparse Tick mutated the flat projection or lost a page")
	}

	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 6, 3, 3, 3
	if err := n.installWork(authority.WorkSnapshot{
		Records: []authority.Record{first}, Indexed: []foundation.EntityID{1, 513}, Revision: 6,
	}); err != nil {
		t.Fatal(err)
	}
	current := n.projection.Load()
	if len(current.pages) != 3 || n.scopeRevision != 6 || n.hasLocalReplica(257) || !n.hasLocalReplica(769) ||
		&previous.pages[2].replicas[0] != &current.pages[1].replicas[0] ||
		&previous.pages[3].replicas[0] != &current.pages[2].replicas[0] ||
		previous.pages[0].replicas[0].View.Position.X != 2 || current.pages[0].replicas[0].View.Position.X != 3 {
		t.Fatal("sparse update changed an older snapshot, copied a cold page or lost the scope fence")
	}
	departing.Revision = 5
	if err := n.install(departing); err != nil || n.projection.Load() != current {
		t.Fatalf("an older authority row restored an omitted replica: %v", err)
	}
	selection := projectionRange(1024)
	selection.GlobalKind = first.State.Spec.Kind
	visible := n.localSelectedReplicas(selection)
	if len(visible) != 3 || visible[0].View.ID != 1 || visible[1].View.ID != 513 || visible[2].View.ID != 769 {
		t.Fatalf("ordered selection did not traverse all pages: %+v", visible)
	}
	visible[0].View.Components["appearance"][0] = 9
	if current.pages[0].replicas[0].View.Components["appearance"][0] != 1 {
		t.Fatal("observer mutated immutable page contents")
	}

	restarted, _ := projectionFixture(t)
	restarted.config.DurableSparseProjection = true
	restarted.member.Incarnation = "restart"
	restarted.feed = meshreplica.NewFeed("restart", 16)
	recovered := first
	recovered.Authority.Incarnation, recovered.Authority.Epoch, recovered.Revision = restarted.member.Incarnation, 2, 9
	if err := restarted.installWork(authority.WorkSnapshot{
		Records: []authority.Record{recovered, cold, later}, Indexed: []foundation.EntityID{1, 513, 769}, Revision: 9,
	}); err != nil {
		t.Fatal(err)
	}
	selection.Generation, selection.After = "boot", 1
	resync, err := restarted.feed.Frame(selection)
	if err != nil || !resync.Reset || resync.Generation != "restart" || len(resync.Changes) != 1 ||
		resync.Changes[0].Replica.Epoch != 2 || restarted.hasLocalReplica(513) || restarted.scopeRevision != 9 {
		t.Fatalf("restart published stale authority or failed to reset observer generation: %+v %v", resync, err)
	}
}

func TestSparseProjectionBudgetFallsBackBeforeMutation(t *testing.T) {
	n, template := projectionFixture(t)
	n.config.DurableSparseProjection = true
	template.State.Components = nil
	rows := make([]authority.Record, maxSparseProjectionRows+1)
	ids := make([]foundation.EntityID, len(rows))
	for i := range rows {
		ids[i] = foundation.EntityID(i + 1)
		rows[i] = template
		rows[i].Authority.Entity, rows[i].State.ID = ids[i], ids[i]
	}
	if err := n.install(rows...); err != nil {
		t.Fatal(err)
	}
	rows[0].Revision, rows[0].State.Version, rows[0].State.ViewVersion, rows[0].State.Position.X = 2, 2, 2, 1
	if err := n.installWork(authority.WorkSnapshot{Records: rows[:1], Indexed: ids, Revision: 2}); err != nil {
		t.Fatal(err)
	}
	previous := n.projection.Load()
	if len(previous.pages) == 0 {
		t.Fatal("sparse Tick did not establish the paged projection")
	}
	for i := range rows {
		rows[i].Revision, rows[i].State.Version, rows[i].State.ViewVersion = 3, 3, 3
		rows[i].State.Position.X = 2
	}
	n.projectionMu.Lock()
	applied, err := n.installSparseProjection(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: 3}, tickPublicationRows{}, nil)
	n.projectionMu.Unlock()
	if err != nil || applied || n.scopeRevision != 2 || n.known[1].revision != 2 || n.projection.Load() != previous {
		t.Fatalf("staging overflow partially installed a patch: handled=%t, err=%v", applied, err)
	}
	if err := n.installWork(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: 3}); err != nil {
		t.Fatal(err)
	}
	next := n.projection.Load()
	visible := n.localSelectedReplicas(projectionRange(10))
	if len(next.pages) == 0 || len(visible) != len(rows) || visible[0].View.Position.X != 2 || n.scopeRevision != 3 ||
		n.known[ids[len(ids)-1]].revision != 3 || previous.pages[0].replicas[0].View.Position.X != 1 {
		t.Fatal("full fallback lost the paged format, changed an older snapshot or dropped an oversized change")
	}
}

func BenchmarkInstallScopedMotionProjection(b *testing.B) {
	benchmarkInstallScopedMotionProjection(b, 12500, 625, 1)
}

func BenchmarkInstallDenseScopedMotionProjection(b *testing.B) {
	benchmarkInstallScopedMotionProjection(b, 12500, 1250, 1)
}

func BenchmarkInstallStripedScopedMotionProjection(b *testing.B) {
	for _, movers := range []int{625, 1250} {
		b.Run(fmt.Sprint(movers), func(b *testing.B) {
			benchmarkInstallScopedMotionProjection(b, 12500, movers, 8)
		})
	}
}

func BenchmarkInstallLargeStripedScopedMotionProjection(b *testing.B) {
	benchmarkInstallScopedMotionProjection(b, 125000, 1250, 8)
}

func benchmarkInstallScopedMotionProjection(b *testing.B, total, movers, stride int) {
	b.Helper()
	for _, tc := range []struct {
		name   string
		sparse bool
	}{
		{"full", false},
		{"patch", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			n, template := projectionFixture(b)
			n.config.DurableSparseProjection = tc.sparse
			template.State.Components = map[string]entity.Component{
				"appearance": {Public: true, Data: make([]byte, 32)},
				"server-ai":  {Data: make([]byte, 48)},
			}
			rows := make([]authority.Record, total)
			ids := make([]foundation.EntityID, total)
			for i := range rows {
				ids[i] = foundation.EntityID(i*stride + 1)
				rows[i] = template
				rows[i].Authority.Entity, rows[i].State.ID = ids[i], ids[i]
			}
			if err := n.install(rows...); err != nil {
				b.Fatal(err)
			}
			// Compare established publication paths after the first sparse patch.
			rows[0].Revision, rows[0].State.Version, rows[0].State.ViewVersion = 2, 2, 2
			if err := n.installWork(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: 2}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				horizon := int64(i + 3)
				for j := range rows[:movers] {
					rows[j].Revision = horizon
					rows[j].State.Version++
					rows[j].State.ViewVersion++
					rows[j].State.Position.X++
				}
				if err := n.installWork(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: horizon}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			projected := n.localSelectedReplicas(projectionRange(float64(b.N + 1)))
			if len(projected) != total || projected[movers-1].View.Position.X != float64(b.N) ||
				projected[movers].View.Position.X != 0 {
				b.Fatal("projection failed to apply the movers and keep the static roster")
			}
		})
	}
}
