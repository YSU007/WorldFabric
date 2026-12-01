package entity

import (
	"bytes"
	"testing"

	"distributed_world_engine/engine/foundation"
)

var profilePublicViewSink View

func BenchmarkProfilePublicView(b *testing.B) {
	snapshot := Snapshot{
		ID: 1, Version: 19, ViewVersion: 7,
		Spec: Spec{Kind: "troop", Position: foundation.Vec2{X: 200, Y: 100}, Components: map[string]Component{
			"slg.name":   {Public: true, Data: []byte("north-troop-134")},
			"slg.owner":  {Public: true, Data: []byte("north")},
			"slg.units":  {Public: true, Data: []byte("10000")},
			"slg.route":  {Public: true, Data: bytes.Repeat([]byte("x"), 240)},
			"slg.status": {Public: true, Data: []byte("marching")},
		}},
	}
	b.Run("restore", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			record, err := Restore(snapshot)
			if err != nil {
				b.Fatal(err)
			}
			profilePublicViewSink = record.View()
		}
	})
	b.Run("snapshot", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			view, err := snapshot.PublicView()
			if err != nil {
				b.Fatal(err)
			}
			profilePublicViewSink = view
		}
	})
}
