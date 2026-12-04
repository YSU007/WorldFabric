package v1

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestWideDeltaBoundsDerivedEventsWithoutDiscardingState(t *testing.T) {
	before, after := Snapshot{}, Snapshot{}
	for i := range MaxWideViewport {
		before.Entities = append(before.Entities, Entity{ID: foundation.EntityID(i + 1), ViewVersion: 1})
		after.Entities = append(after.Entities, Entity{ID: foundation.EntityID(MaxWideViewport + i + 1), ViewVersion: 1})
	}
	var sequence uint64
	const budget = 1024
	delta := CompareWithEventLimit(before, after, "wide-stream", &sequence, budget)
	if len(delta.Upsert) != MaxWideViewport || len(delta.Remove) != MaxWideViewport || len(delta.Events) != budget ||
		delta.DerivedDropped != 2*MaxWideViewport-budget || sequence != budget {
		t.Fatalf("bounded comparison changed state or lost event loss evidence: upsert=%d remove=%d events=%d dropped=%d last=%d",
			len(delta.Upsert), len(delta.Remove), len(delta.Events), delta.DerivedDropped, sequence)
	}
	for i, event := range delta.Events {
		if event.Type != "observed.enter" || event.EventOrigin != DerivedObservation || event.Sequence != uint64(i+1) {
			t.Fatalf("incorrect derived sequence or origin: %+v", event)
		}
	}
}

func TestCompactMovementPreservesFullProjectionAndEventProvenance(t *testing.T) {
	const first = foundation.EntityID(9_007_199_254_740_993)
	before := Snapshot{WorldID: "world", SpaceID: "space", InstanceID: "runtime"}
	for i := range 7 {
		before.Entities = append(before.Entities, Entity{
			ID: first + foundation.EntityID(i), AuthorityCell: "west", SpatialCell: "west",
			Velocity: &foundation.Vec2{X: 8}, Version: 100, ViewVersion: 200, Epoch: 7, Kind: "actor",
		})
	}
	after := before
	after.Entities = append([]Entity(nil), before.Entities[:6]...)
	for i := range after.Entities {
		after.Entities[i].Position.X = 8
		after.Entities[i].Version, after.Entities[i].ViewVersion = 101, 201
	}
	after.Entities[0].Version = 0 // The wire may omit an absent committed version.
	after.Entities[1].AuthorityCell = "east"
	after.Entities[2].SpatialCell = "east"
	after.Entities[3].Velocity = nil
	after.Entities[4].Epoch++
	after.Entities[5].Position = before.Entities[5].Position
	after.Entities = append(after.Entities, Entity{ID: first + 7, Epoch: 2, Kind: "new"})
	var fullSeq, compactSeq uint64
	full := Compare(before, after, "live", &fullSeq)
	compact := CompareWithMotion(before, after, "live", &compactSeq, 1024)
	if len(full.Moves) != 0 || len(compact.Moves) != 1 || compact.Moves[0].ID != first ||
		len(compact.Upsert) != len(full.Upsert)-1 || !reflect.DeepEqual(compact.Events, full.Events) ||
		!reflect.DeepEqual(compact.Remove, full.Remove) || compactSeq != fullSeq {
		t.Fatalf("compact delta does not preserve state or events: %+v", compact)
	}
	wire, err := json.Marshal(compact)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Delta
	if err := json.Unmarshal(wire, &decoded); err != nil || len(decoded.Moves) != 1 {
		t.Fatalf("compact wire rejected: %v", err)
	}
	move := decoded.Moves[0]
	reconstructed := before.Entities[0]
	reconstructed.Position, reconstructed.Version, reconstructed.ViewVersion = move.Position, move.Version, move.ViewVersion
	if !sameEntity(reconstructed, after.Entities[0]) || move.ID != first ||
		!reflect.DeepEqual(decoded.Upsert, compact.Upsert) {
		t.Fatalf("precision or canonical state lost during round trip: %+v", decoded)
	}
}

func TestDerivedEventsCarrySelectedSampleAndLastKnownState(t *testing.T) {
	before := Snapshot{WorldID: "world", SpaceID: "space", InstanceID: "instance", TopologyVersion: 1,
		Entities: []Entity{{ID: 1, SpatialCell: "left", AuthorityCell: "left", Epoch: 1, Version: 7}, {ID: 2, Version: 11}}}
	tick, simulation := foundation.TickID(1<<63), foundation.SimTime(1<<63-1)
	now := time.Date(2026, time.December, 4, 1, 2, 3, 0, time.UTC)
	after := Snapshot{WorldID: "world", SpaceID: "space", InstanceID: "instance", TopologyVersion: 2, SampledAt: now,
		Tick: &tick, SimTimeNS: &simulation,
		Entities: []Entity{{ID: 1, SpatialCell: "right", AuthorityCell: "right", Epoch: 2, Version: 8}, {ID: 3, Version: 9}}}
	var seq uint64
	result := Compare(before, after, "stream", &seq)
	if len(result.Events) != 4 {
		t.Fatalf("incorrect changes: %+v", result.Events)
	}
	expected := []struct {
		kind, id string
		version  foundation.Version
	}{
		{"observed.authority.changed", "stream:1", 8},
		{"observed.spatial.changed", "stream:2", 8},
		{"observed.enter", "stream:3", 9},
		{"observed.leave", "stream:4", 11},
	}
	for i, event := range result.Events {
		want := expected[i]
		if event.Type != want.kind || event.ID != want.id || event.StateVersion != want.version ||
			event.SchemaVersion != Version || event.EventOrigin != DerivedObservation || event.EventClass != EventClassObservation ||
			event.Sequence != uint64(i+1) || event.SourceID != "instance" || event.SourceGeneration != "stream" ||
			event.InstanceID != after.InstanceID || event.SpaceID != after.SpaceID || event.WorldID != after.WorldID ||
			event.TopologyVersion != 2 || event.LogicalTick == nil || *event.LogicalTick != tick ||
			event.SimTimeNS == nil || *event.SimTimeNS != simulation || !event.Timestamp.Equal(now) ||
			event.CommandID != "" || event.MigrationID != "" || event.TraceID != "" || event.SpanID != "" {
			t.Fatalf("incorrect sample provenance: %+v", event)
		}
	}
	after.Tick, after.SimTimeNS, after.TopologyVersion = nil, nil, 0
	result = Compare(before, after, "stream", &seq)
	for _, event := range result.Events {
		if event.LogicalTick != nil || event.SimTimeNS != nil || event.TopologyVersion != 0 {
			t.Fatalf("derived event invented unavailable sample time or geometry: %+v", event)
		}
	}
}
