package meshnode

import (
	"bytes"
	"errors"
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

func BenchmarkInstallChangedPublic(b *testing.B) {
	for _, tc := range []struct {
		name    string
		private bool
	}{
		{"public_only", false},
		{"private_4KiB", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			n, record := projectionFixture(b)
			record.State.Components["appearance"] = entity.Component{Data: bytes.Repeat([]byte{1}, 32), Public: true}
			if !tc.private {
				delete(record.State.Components, "server-ai")
			}
			if err := n.install(record); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				record.Revision++
				record.State.Version++
				record.State.ViewVersion++
				record.State.Position.X++
				if err := n.install(record); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			view := n.projection.Load().replicas[0].View
			if view.Position != record.State.Position || view.Version != record.State.ViewVersion ||
				len(view.Components) != 1 || len(view.Components["appearance"]) != 32 {
				b.Fatalf("publication drifted from moving state: %+v", view)
			}
		})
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

func TestInstallChangedPublicPreservesDetachedProjectionAndRevision(t *testing.T) {
	n, initial := projectionFixture(t)
	if err := n.install(initial); err != nil {
		t.Fatal(err)
	}
	before := n.projection.Load()
	current := initial
	current.Revision++
	current.Authority.Epoch++
	current.State.Position.X = 1
	current.State.Components = map[string]entity.Component{
		"appearance": {Data: []byte("arrival"), Public: true},
		"server-ai":  {Data: []byte("private")},
	}
	if err := n.install(current); err != nil {
		t.Fatal(err)
	}
	after := n.projection.Load()
	if after == before || len(after.replicas) != 1 ||
		after.replicas[0].Epoch != current.Authority.Epoch ||
		after.replicas[0].View.Version != initial.State.ViewVersion {
		t.Fatalf("arrival with the same public version was not published by epoch: %+v", after)
	}
	current.State.Components["appearance"].Data[0] = 'x'
	visible := after.replicas[0].View
	if visible.Position != current.State.Position || string(visible.Components["appearance"]) != "arrival" ||
		len(visible.Components) != 1 {
		t.Fatalf("published view aliases the caller or contains private data: %+v", visible)
	}
	invalid := current
	invalid.Revision++
	invalid.State.Version++
	invalid.State.ViewVersion++
	invalid.State.Components["server-ai"] = entity.Component{Data: make([]byte, entity.MaxComponentBytes+1)}
	if err := n.install(invalid); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("invalid private state admitted on the changed-public path: %v", err)
	}
	if err := n.install(initial); err != nil {
		t.Fatal(err)
	}
	if n.projection.Load() != after || n.known[current.Authority.Entity].revision != current.Revision {
		t.Fatal("invalid or older snapshot changed the published projection or its revision")
	}
}
