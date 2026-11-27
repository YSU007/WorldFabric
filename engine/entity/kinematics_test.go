package entity_test

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

func TestSnapshotApplyKinematicsMatchesRecord(t *testing.T) {
	original := entity.Snapshot{ID: 1, Version: 5, ViewVersion: 3, Spec: entity.Spec{
		Kind: "unit", Velocity: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"private": {Data: []byte("payload")}},
	}}
	for _, command := range []entity.Command{
		{Target: 1, Kind: entity.Move, Vector: foundation.Vec2{X: 2}},
		{Target: 1, Kind: entity.Move},
		{Target: 1, Kind: entity.SetVelocity},
		{Target: 1, Kind: entity.SetVelocity, ExpectedVersion: 1},
		{Target: 2, Kind: entity.Move},
		{Target: 1, Kind: entity.Move, Vector: foundation.Vec2{X: math.Inf(1)}},
	} {
		snapshot := original
		record, err := entity.Restore(original)
		if err != nil {
			t.Fatal(err)
		}
		wantErr := record.Apply(command)
		if err := snapshot.ApplyKinematics(command); !errors.Is(err, wantErr) ||
			!reflect.DeepEqual(snapshot, record.Snapshot()) {
			t.Fatalf("kinematics of %+v diverged from Record.Apply: %+v, %v, wanted %+v, %v", command, snapshot, err, record.Snapshot(), wantErr)
		}
	}
	snapshot := original
	if err := snapshot.ApplyKinematics(entity.Command{Target: 1, Kind: entity.SetComponent, Key: "private"}); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("component command escaped kinematics boundary: %v", err)
	}
	snapshot.Version = math.MaxUint64
	if err := snapshot.ApplyKinematics(entity.Command{Target: 1, Kind: entity.SetVelocity}); !errors.Is(err, entity.ErrExhausted) {
		t.Fatalf("whole-state version exhaustion was not preserved: %v", err)
	}
}
