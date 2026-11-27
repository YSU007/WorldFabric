package entity

import (
	"errors"
	"math"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestMoveAndSetComponentPublishesOneVersion(t *testing.T) {
	record, err := NewRecord(1, Spec{Kind: "troop"})
	if err != nil {
		t.Fatal(err)
	}
	command := Command{Target: 1, Kind: MoveAndSetComponent, Vector: foundation.Vec2{X: 3},
		Key: "status", Component: Component{Public: true, Data: []byte("arrived")}, ExpectedVersion: 1}
	if err := record.Apply(command); err != nil {
		t.Fatal(err)
	}
	command.Component.Data[0] = 'X'
	view := record.View()
	if view.Version != 2 || view.Position != command.Vector || string(view.Components["status"]) != "arrived" {
		t.Fatalf("unexpected compound result %+v", view)
	}
	command.Vector.X = 5
	if err := record.Apply(command); !errors.Is(err, ErrVersionConflict) || record.View().Position != view.Position {
		t.Fatalf("stale compound mutation changed position: %v", err)
	}
	command.ExpectedVersion = 0
	command.Vector.X = math.NaN()
	if err := record.Apply(command); !errors.Is(err, ErrInvalid) || string(record.View().Components["status"]) != "arrived" {
		t.Fatalf("invalid position changed component: %v", err)
	}
}
