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

// BenchmarkInstallSparsePublication models installing one Activate batch or
// refreshing the indexed view after one Tick. Each cell starts with 1250
// replicated records. A sample generation changes a fixed subset.
func BenchmarkInstallSparsePublication(b *testing.B) {
	for _, variant := range []struct {
		name  string
		width int
		full  bool
	}{
		{"activate-12", 12, false},
		{"tick-64", 64, true},
	} {
		b.Run(variant.name, func(b *testing.B) {
			n, row := projectionFixture(b)
			row.State.Components = map[string]entity.Component{
				"appearance": {Data: bytes.Repeat([]byte{1}, 32), Public: true},
				"server-ai":  {Data: bytes.Repeat([]byte{2}, 48)},
			}
			rows := make([]authority.Record, 1250)
			ids := make([]foundation.EntityID, len(rows))
			for i := range rows {
				id := foundation.EntityID(i + 1)
				ids[i] = id
				rows[i] = row
				rows[i].Authority.Entity = id
				rows[i].State.ID = id
			}
			if err := n.install(rows...); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				horizon := int64(i + 2)
				for j := range rows[:variant.width] {
					rows[j].Revision = horizon
					rows[j].State.ViewVersion++
					rows[j].State.Version++
					rows[j].State.Position.X = float64(horizon)
				}
				var err error
				if variant.full {
					err = n.installWork(authority.WorkSnapshot{Records: rows, Indexed: ids, Revision: horizon})
				} else {
					err = n.install(rows[:variant.width]...)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			got := n.projection.Load().replicas
			if len(got) != len(rows) || got[0].View.Position.X != float64(b.N+1) ||
				got[variant.width].View.Position.X != 0 || got[len(got)-1].View.ID != ids[len(ids)-1] {
				b.Fatal("publication did not retain the cell and apply each sparse update")
			}
		})
	}
}
