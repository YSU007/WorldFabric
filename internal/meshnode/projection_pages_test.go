package meshnode

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
)

func TestV5SparseProjectionRetainsPagesAndFullInventorySemantics(t *testing.T) {
	base, template := projectionFixture(t)
	paged, _ := projectionFixture(t)
	paged.config.EventDeadlineWorkIndex, paged.config.EventDeadlinePagedProjection = true, true
	var seed authority.WorkSnapshot
	seed.Revision = 10
	for _, id := range []foundation.EntityID{1, 200, 257, 513, 700} {
		seed.Records = append(seed.Records, projectionSeed(template, id, int64(len(seed.Records)+1)))
		seed.Indexed = append(seed.Indexed, id)
	}
	both := []*Node{base, paged}
	for _, n := range both {
		if err := n.installWork(seed); err != nil {
			t.Fatal(err)
		}
	}
	request := projectionRange(1024)
	equal := func(after uint64) {
		t.Helper()
		want := request
		want.Generation, want.After = "boot", after
		left, leftErr := base.feed.Frame(want)
		right, rightErr := paged.feed.Frame(want)
		if leftErr != nil || rightErr != nil || !reflect.DeepEqual(left, right) ||
			!reflect.DeepEqual(base.localSelectedReplicas(want), paged.localSelectedReplicas(want)) {
			t.Fatalf("projection/frame divergence: %+v %v, %+v %v", left, leftErr, right, rightErr)
		}
	}
	install := func(rows ...authority.Record) {
		t.Helper()
		for _, n := range both {
			if err := n.install(rows...); err != nil {
				t.Fatal(err)
			}
		}
	}
	equal(0)
	first := seed.Records[0]
	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 11, 2, 2, 2
	removed := seed.Records[2]
	removed.Revision, removed.Authority.Node, removed.Authority.Epoch = 12, "remote", 2
	install(removed, first)
	before := paged.projection.Load()
	m := &paged.load.eventProjection
	if m.publications.Load() != 1 || m.changes.Load() != 2 || m.rebuiltPages.Load() != 2 || m.copiedRows.Load() != 2 {
		t.Fatal("the first patch did not attribute exactly its touched pages and copied replicas")
	}
	if before.pages == nil || len(before.pages) != 2 || paged.hasLocalReplica(257) {
		t.Fatal("the sparse patch did not drop an empty page")
	}
	equal(1)
	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 13, 3, 3, 3
	install(first, projectionSeed(template, 128, 14), projectionSeed(template, 256, 15))
	after := paged.projection.Load()
	if len(after.pages) != 3 || &before.pages[1].replicas[0] != &after.pages[2].replicas[0] ||
		before.pages[0].replicas[0].View.Position.X != 2 || after.pages[0].replicas[0].View.Position.X != 3 {
		t.Fatal("untouched page was copied or an earlier page changed")
	}
	install(projectionSeed(template, 767, 17), first)
	equal(2)

	// A rejected multirow patch cannot advance either the feed or storage
	// revisions. The valid record is replayable at its original revision.
	latest := paged.projection.Load()
	good := first
	good.Revision, good.State.Version, good.State.ViewVersion = 19, 4, 4
	bad := seed.Records[3]
	bad.Revision, bad.Authority.Epoch = 20, 0
	if err := paged.install(good, bad); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("bad patch returned %v", err)
	}
	if paged.projection.Load() != latest || paged.known[1].revision != first.Revision {
		t.Fatal("rejected sparse patch advanced a local publication")
	}
	equal(3)
	install(good)

	// A full horizon can remove an omitted older record, but not a later
	// arrival. Late sparse updates cannot restore an already absent ID.
	retained := projectionSeed(template, 800, 25)
	install(retained)
	for _, n := range both {
		if err := n.installWork(authority.WorkSnapshot{Revision: 22}); err != nil {
			t.Fatal(err)
		}
	}
	install(projectionSeed(template, 513, 21))
	if paged.hasLocalReplica(513) || !paged.hasLocalReplica(retained.Authority.Entity) || paged.scopeRevision != 22 {
		t.Fatal("work horizon retired a later arrival or resurrected an older record")
	}
	equal(4)
}

func TestV5ProjectionPagesRemainImmutableUnderConcurrentPatchesAndAppends(t *testing.T) {
	n, template := projectionFixture(t)
	n.config.EventDeadlineWorkIndex, n.config.EventDeadlinePagedProjection = true, true
	initial := []authority.Record{projectionSeed(template, 1, 1), projectionSeed(template, 300, 2)}
	if err := n.install(initial...); err != nil {
		t.Fatal(err)
	}
	old := n.projection.Load()
	var readers sync.WaitGroup
	readers.Add(2)
	for range 2 {
		go func() {
			defer readers.Done()
			for range 128 {
				rows := n.localSelectedReplicas(projectionRange(1024))
				if len(rows) < len(initial) || rows[0].View.ID != 1 {
					t.Errorf("reader saw an incomplete projection: %+v", rows)
					return
				}
				for i := 1; i < len(rows); i++ {
					if rows[i-1].View.ID >= rows[i].View.ID {
						t.Errorf("reader saw unordered projection: %+v", rows)
						return
					}
				}
			}
		}()
	}
	r := initial[0]
	for id := foundation.EntityID(301); id <= 380; id++ {
		if err := n.install(projectionSeed(template, id, int64(id*2))); err != nil {
			t.Error(err)
			break
		}
		r.Revision = int64(id*2 + 1)
		r.State.Version++
		r.State.ViewVersion++
		r.State.Position.X = 2
		if err := n.install(r); err != nil {
			t.Error(err)
			break
		}
	}
	readers.Wait()
	if old.pages[0].replicas[0].View.Position.X != 1 || len(old.pages[1].replicas) != 1 || !n.hasLocalReplica(380) {
		t.Fatal("earlier paged snapshot changed or final append was lost")
	}
}

func BenchmarkInstallV5SparseProjection(b *testing.B) {
	const entities = 13_750
	for _, stride := range []int{1, 8} {
		for _, changes := range []int{1, 12} {
			for _, paged := range []bool{false, true} {
				b.Run(fmt.Sprintf("stride_%d/changes_%d/paged_%t", stride, changes, paged), func(b *testing.B) {
					n, template := projectionFixture(b)
					template.State.Components = map[string]entity.Component{
						"name":   {Public: true, Data: []byte("marching troop")},
						"march":  {Public: true, Data: make([]byte, 128)},
						"orders": {Data: make([]byte, 64)},
					}
					initial := make([]authority.Record, entities)
					for i := range initial {
						initial[i] = projectionSeed(template, foundation.EntityID(i*stride+1), int64(i+1))
					}
					if err := n.install(initial...); err != nil {
						b.Fatal(err)
					}
					n.config.EventDeadlineWorkIndex, n.config.EventDeadlinePagedProjection = true, paged
					dirty := make([]authority.Record, changes)
					for i := range dirty {
						dirty[i] = initial[(i+1)*entities/(len(dirty)+1)]
					}
					var revision int64 = entities
					advance := func() {
						for i := range dirty {
							revision++
							dirty[i].Revision = revision
							dirty[i].State.Version++
							dirty[i].State.ViewVersion++
							dirty[i].State.Position.X++
						}
						if err := n.install(dirty...); err != nil {
							b.Fatal(err)
						}
					}
					advance()
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						advance()
					}
					b.StopTimer()
					var visible []ghost.Replica
					if got := n.projection.Load(); paged {
						for _, entry := range got.pages {
							visible = append(visible, entry.replicas...)
						}
					} else {
						visible = got.replicas
					}
					if len(visible) != entities || !n.hasLocalReplica(dirty[0].Authority.Entity) {
						b.Fatal("patch lost an unrelated entity or failed to publish")
					}
				})
			}
		}
	}
}
