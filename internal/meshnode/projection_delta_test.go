package meshnode

import (
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestProjectionPatchRetainsNewerActivationAndRejectsInvalidBatch(t *testing.T) {
	n, template := projectionFixture(t)
	row := func(id foundation.EntityID, revision int64) authority.Record {
		r := template
		r.Revision = revision
		r.Authority.Entity = id
		r.State.ID = id
		r.State.Position.X = float64(id)
		return r
	}
	first, removed, newer, added := row(1, 1), row(2, 2), row(3, 9), row(4, 5)
	if err := n.install(newer, removed, first); err != nil {
		t.Fatal(err)
	}
	region := foundation.Bounds{Min: foundation.Vec2{}, Max: foundation.Vec2{X: 10, Y: 1}}
	baseline, err := n.feed.Frame(mesh.ReplicaRequest{Bounds: region})
	if err != nil {
		t.Fatal(err)
	}
	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 4, 2, 2, 6
	err = n.installWork(authority.WorkSnapshot{Records: []authority.Record{first, added}, Indexed: []foundation.EntityID{1, 4}, Revision: 5})
	if err != nil {
		t.Fatal(err)
	}
	views := n.projection.Load()
	if len(views.replicas) != 3 || views.replicas[0].View.ID != 1 || views.replicas[0].View.Position.X != 6 ||
		views.replicas[1].View.ID != 3 || views.replicas[2].View.ID != 4 {
		t.Fatalf("invalid view after patch: %+v", views)
	}
	request := mesh.ReplicaRequest{Bounds: region, Generation: baseline.Generation, After: baseline.Sequence}
	delta, err := n.feed.Frame(request)
	if err != nil || len(delta.Changes) != 3 || delta.Changes[0].ID != 1 ||
		delta.Changes[1].ID != 2 || delta.Changes[1].Replica != nil || delta.Changes[2].ID != 4 {
		t.Fatalf("invalid feed after patch: %+v, %v", delta, err)
	}
	if err := n.install(removed); err != nil || n.projection.Load() != views {
		t.Fatalf("late activation changed the projection: %v", err)
	}

	first.Revision, first.State.Version, first.State.ViewVersion, first.State.Position.X = 6, 3, 3, 8
	added.Revision = 6
	added.State.Version = 0
	added.State.ViewVersion = 0
	if err := n.installWork(authority.WorkSnapshot{Records: []authority.Record{first, added}, Indexed: []foundation.EntityID{1, 4}, Revision: 6}); err != entity.ErrInvalid {
		t.Fatalf("invalid patch returned %v", err)
	}
	after, err := n.feed.Frame(request)
	if err != nil || !reflect.DeepEqual(after, delta) || n.scopeRevision != 5 ||
		n.known[1].revision != 4 || n.projection.Load() != views {
		t.Fatalf("invalid patch changed a published or staged view: %+v, %v", after, err)
	}
}
