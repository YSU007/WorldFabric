package meshreplica

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/protocol/mesh"
)

func TestTileCountsFollowAcceptedFeedPublications(t *testing.T) {
	ctx := context.Background()
	f := NewFeed("publisher", 2)
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -8, Y: -4}, Max: foundation.Vec2{X: 8, Y: 4}}
	if err := f.EnableTileIndex(bounds, 2); err != nil {
		t.Fatal(err)
	}
	query := spatial.TileRange{Level: 1, Width: 2, Height: 2}
	inspect := func(first, second, count, sequence uint64) TilePublication {
		t.Helper()
		p, err := f.SpatialTiles(ctx, query)
		if err != nil || p.EntityCount != count || p.Tiles[2].Entities != first || p.Tiles[3].Entities != second || p.Sequence != sequence {
			t.Fatalf("tile page = %+v, want bins %d and %d and total %d at sequence %d: %v", p, first, second, count, sequence, err)
		}
		return p
	}
	inspect(0, 0, 0, 0)
	one, two := testReplica(1, 1, -2), testReplica(2, 1, 2)
	publish(t, f, one, two)
	before := inspect(1, 1, 2, 1)
	one.View.Version++
	one.View.Position.X = 3
	invalid := []mesh.ReplicaChange{{ID: 1, Replica: &one}, {ID: 1}}
	if err := f.ApplyChanges(invalid); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("duplicate patch = %v", err)
	}
	if p := inspect(1, 1, 2, 1); p.Revision != before.Revision {
		t.Fatalf("rejected patch advanced the index: %+v", p)
	}
	if err := f.ApplyChanges([]mesh.ReplicaChange{{ID: 1, Replica: &one}, {ID: 2}}); err != nil {
		t.Fatal(err)
	}
	inspect(0, 1, 1, 2)
	three := testReplica(3, 1, -7)
	if err := f.Add(three); err != nil {
		t.Fatal(err)
	}
	inspect(1, 1, 2, 3)
	one.View.Version++
	one.View.Position.X = 9
	publish(t, f, one, three)
	if _, err := f.SpatialTiles(ctx, query); !errors.Is(err, ErrInvalidFeed) {
		t.Fatalf("feed with an out-of-bounds public entity must not return a reassuring tile: %v", err)
	}
	publish(t, f, three)
	inspect(1, 0, 1, 5)
}
