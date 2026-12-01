package meshnode

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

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
			handled, err := n.installSparseProjection(authority.WorkSnapshot{Records: rows[:movers], Indexed: indexed, Revision: 2})
			n.projectionMu.Unlock()
			if err != nil || !handled {
				t.Fatalf("sparse publication declined %d movers and one departure: handled=%t err=%v", movers, handled, err)
			}
			projection := n.projection.Load().replicas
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
	if len(views.replicas) != 3 || views.replicas[0].View.ID != 1 || views.replicas[0].View.Position.X != 6 ||
		views.replicas[0].Epoch != 2 || views.replicas[1].View.ID != 3 || views.replicas[2].View.ID != 4 ||
		n.hasLocalReplica(2) || !n.hasLocalReplica(4) {
		t.Fatalf("handoff or later activation lost from the ordered projection: %+v", views)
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
	previous := n.projection.Load()
	for i := range rows {
		rows[i].Revision, rows[i].State.Version, rows[i].State.ViewVersion = 2, 2, 2
		rows[i].State.Position.X = 1
	}
	n.projectionMu.Lock()
	applied, err := n.installSparseProjection(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: 2})
	n.projectionMu.Unlock()
	if err != nil || applied || n.scopeRevision != 0 || n.known[1].revision != 1 || n.projection.Load() != previous {
		t.Fatalf("staging overflow partially installed a patch: handled=%t, err=%v", applied, err)
	}
	if err := n.installWork(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: 2}); err != nil {
		t.Fatal(err)
	}
	next := n.projection.Load()
	if len(next.replicas) != len(rows) || next.replicas[0].View.Position.X != 1 || n.scopeRevision != 2 ||
		n.known[ids[len(ids)-1]].revision != 2 {
		t.Fatal("full publication did not handle the oversized change set")
	}
}

func BenchmarkInstallScopedMotionProjection(b *testing.B) {
	benchmarkInstallScopedMotionProjection(b, 625)
}

func BenchmarkInstallDenseScopedMotionProjection(b *testing.B) {
	benchmarkInstallScopedMotionProjection(b, 1250)
}

func benchmarkInstallScopedMotionProjection(b *testing.B, movers int) {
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
			const total = 12500
			rows := make([]authority.Record, total)
			ids := make([]foundation.EntityID, total)
			for i := range rows {
				ids[i] = foundation.EntityID(i + 1)
				rows[i] = template
				rows[i].Authority.Entity, rows[i].State.ID = ids[i], ids[i]
			}
			if err := n.install(rows...); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				horizon := int64(i + 2)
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
			projected := n.projection.Load().replicas
			if len(projected) != total || projected[movers-1].View.Position.X != float64(b.N) ||
				projected[movers].View.Position.X != 0 {
				b.Fatal("projection failed to apply the movers and keep the static roster")
			}
		})
	}
}
