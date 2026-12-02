package meshnode

import (
	"errors"
	"maps"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
)

func TestDenseProjectionRejectsAtomicallyAndRetriesSameRevision(t *testing.T) {
	for _, tc := range []struct {
		name       string
		population int
		sparse     bool
		badView    bool
	}{
		{name: "dense feed rejects", population: 4},
		{name: "dense view rejects before feed", population: 4, badView: true},
		{name: "sparse budget falls back", population: maxSparseProjectionRows + 2, sparse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, template := projectionFixture(t)
			n.config.DurableSparseProjection = tc.sparse
			template.State.Components = nil
			var oldRecords []authority.Record
			var oldIDs []foundation.EntityID
			for i := range tc.population {
				id := foundation.EntityID(i + 1)
				oldRecords = append(oldRecords, projectionSeed(template, id, 1))
				oldIDs = append(oldIDs, id)
			}
			if err := n.installWork(authority.WorkSnapshot{Records: oldRecords, Indexed: oldIDs, Revision: 1}); err != nil {
				t.Fatal(err)
			}
			n.projectionExceptions = projectionScopeExceptions{oldIDs[0]: {}}
			exceptions := maps.Clone(n.projectionExceptions)
			before, beforeKnown, beforeScope := n.projection.Load(), maps.Clone(n.known), n.scopeRevision
			region := projectionRange(float64(tc.population + 1))
			beforeFrame, err := n.feed.Frame(region)
			if err != nil {
				t.Fatal(err)
			}
			retired := oldIDs[len(oldIDs)-1]
			updated := authority.WorkSnapshot{Records: oldRecords[:len(oldRecords)-1], Indexed: oldIDs[:len(oldIDs)-1], Revision: 2}
			for i := range updated.Records {
				row := &updated.Records[i]
				row.Revision, row.State.Version, row.State.ViewVersion = 2, 2, 2
				row.State.Position.X += .5
			}
			last := &updated.Records[len(updated.Records)-1]
			good := *last
			want := meshreplica.ErrInvalidFeed
			if tc.badView {
				last.State.ID = 0
				want = entity.ErrInvalid
			} else {
				last.Authority.Epoch = 0
			}
			if err := n.installWork(updated); !errors.Is(err, want) {
				t.Fatalf("malformed complete publication returned %v, want %v", err, want)
			}
			afterFrame, err := n.feed.Frame(region)
			if err != nil || !reflect.DeepEqual(beforeFrame, afterFrame) || n.projection.Load() != before ||
				!maps.Equal(n.known, beforeKnown) || n.scopeRevision != beforeScope || !maps.Equal(n.projectionExceptions, exceptions) {
				t.Fatalf("rejected publication changed known state, scope, exceptions, or feed: %v", err)
			}
			*last = good
			if err := n.installWork(updated); err != nil {
				t.Fatal(err)
			}
			visible := n.localSelectedReplicas(region)
			region.Generation, region.After = beforeFrame.Generation, beforeFrame.Sequence
			delta, err := n.feed.Frame(region)
			if err != nil || delta.Reset || delta.Sequence != beforeFrame.Sequence+1 || len(delta.Changes) != tc.population ||
				len(visible) != len(updated.Records) || visible[0].View.Position.X != 1.5 || n.hasLocalReplica(retired) ||
				n.known[last.Authority.Entity].revision != updated.Revision || n.scopeRevision != updated.Revision {
				t.Fatalf("same-revision retry lost a replacement, retirement or feed transition: %v", err)
			}
			if len(n.projectionUndo) != 0 || cap(n.projectionUndo) > maxSparseProjectionRows || (tc.sparse && n.projectionUndo != nil) {
				t.Fatal("large or used rollback entries were retained after publication")
			}
			for _, entry := range n.projectionUndo[:cap(n.projectionUndo)] {
				if entry != (projectionUndo{}) {
					t.Fatal("reusable rollback storage still holds a replica")
				}
			}
		})
	}
}

func TestDenseProjectionUndoRestoresRepeatedIDAndProvisionalArrival(t *testing.T) {
	n, template := projectionFixture(t)
	template.State.Components = nil
	if err := n.install(template); err != nil {
		t.Fatal(err)
	}
	old, known := n.projection.Load(), maps.Clone(n.known)
	n.projectionExceptions = projectionScopeExceptions{template.Authority.Entity: {}}
	exceptions := maps.Clone(n.projectionExceptions)
	second, third := template, template
	second.Revision, second.State.Version, second.State.ViewVersion = 2, 2, 2
	second.State.Position.X = 1
	third.Revision, third.State.Version, third.State.ViewVersion = 3, 3, 3
	third.State.Position.X = 2
	third.Authority.Epoch = 0
	arriving := projectionSeed(template, 2, 3)
	if err := n.install(second, arriving, third); !errors.Is(err, meshreplica.ErrInvalidFeed) ||
		n.projection.Load() != old || !maps.Equal(n.known, known) || !maps.Equal(n.projectionExceptions, exceptions) || n.scopeRevision != 0 {
		t.Fatalf("reverse rollback lost the initial row or enrolled an uncommitted arrival: %v", err)
	}
	third.Authority.Epoch = 1
	if err := n.install(second, arriving, third); err != nil || len(n.known) != 2 || n.known[1].revision != 3 ||
		len(n.projectionExceptions) != 2 || !n.hasLocalReplica(2) {
		t.Fatalf("valid unscoped retry failed to add the arrival: %v", err)
	}
}
