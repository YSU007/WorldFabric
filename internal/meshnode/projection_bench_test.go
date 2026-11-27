package meshnode

import (
	"bytes"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func projectionFixture(t testing.TB) (*Node, authority.Record) {
	t.Helper()
	member := mesh.Member{Node: "node", Cell: "cell", Incarnation: "boot"}
	n := &Node{member: member, known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed("boot", 16)}
	record, err := entity.NewRecord(1, entity.Spec{Kind: "npc", Components: map[string]entity.Component{
		"appearance": {Data: bytes.Repeat([]byte{1}, 1024), Public: true},
		"server-ai":  {Data: bytes.Repeat([]byte{2}, 4096)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return n, authority.Record{
		Authority: mesh.Authority{Entity: 1, Node: member.Node, Cell: member.Cell, Incarnation: member.Incarnation, Epoch: 1},
		State:     record.Snapshot(), Revision: 1,
	}
}

func BenchmarkInstallPrivateOnly(b *testing.B) {
	n, record := projectionFixture(b)
	if err := n.install(record); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		record.Revision++
		record.State.Version++
		if err := n.install(record); err != nil {
			b.Fatal(err)
		}
	}
}

func TestInstallPrivateRevisionReusesPublishedView(t *testing.T) {
	n, record := projectionFixture(t)
	if err := n.install(record); err != nil {
		t.Fatal(err)
	}
	first := n.projection.Load()
	record.Revision++
	record.State.Version++
	record.State.Components["server-ai"] = entity.Component{Data: []byte{3}}
	if err := n.install(record); err != nil {
		t.Fatal(err)
	}
	if n.projection.Load() != first || n.known[record.Authority.Entity].revision != record.Revision {
		t.Fatal("private update republished a public projection or did not advance its store revision")
	}
	record.Revision++
	record.State.Version++
	record.State.ViewVersion++
	record.State.Position = foundation.Vec2{X: 3}
	if err := n.install(record); err != nil {
		t.Fatal(err)
	}
	next := n.projection.Load()
	if next == first || next.replicas[0].View.Position != record.State.Position ||
		next.replicas[0].View.Components["server-ai"] != nil {
		t.Fatalf("public update was not published safely: %+v", next.replicas)
	}
}
