package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestWideColdVelocityLimitUsesOriginalTransactionBudget(t *testing.T) {
	for _, tc := range []struct {
		name    string
		groups  int
		loseACK bool
		writes  int
	}{
		{name: "current dense roster", groups: 10, writes: 83},
		{name: "exact write boundary", groups: 23, writes: maxMotionOperationsPerList},
		{name: "one extra guard reaches no transaction", groups: 24},
		{name: "lost boundary acknowledgement", groups: 23, loseACK: true, writes: maxMotionOperationsPerList},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, _, backend, actor, _ := rosterStampFixture(t)
			var inputs []MotionVelocityInput
			for group := range tc.groups {
				if _, err := s.RaiseEntityIDFloor(ctx, foundation.EntityID(group*WideMotionPageWidth)); err != nil {
					t.Fatal(err)
				}
				count := 1
				if group == 0 {
					count += mesh.WideTickVelocityLimit - tc.groups
				}
				for range count {
					_, input := createColdVelocityUnit(t, s, actor)
					inputs = append(inputs, input)
				}
			}
			topology, err := s.TopologyState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			backend.lastWrites, backend.loseStampedWrite = nil, tc.loseACK
			updated, applied, err := s.TryCommitColdVelocities(ctx, actor, "west", topology.Revision, inputs)
			if len(backend.lastWrites) != tc.writes || errors.Is(err, authoritykv.ErrResultUnknown) != tc.loseACK ||
				(err != nil) != tc.loseACK || applied != (tc.writes != 0 && !tc.loseACK) {
				t.Fatalf("cold physical commit: rows=%d writes=%d applied=%t err=%v", len(updated), len(backend.lastWrites), applied, err)
			}
			var revision int64
			for _, input := range inputs {
				id := input.Command.Target
				record, found, err := s.ResolveCommand(ctx, id, input.Key)
				if err != nil || found != (tc.writes != 0) {
					t.Fatalf("operation %d resolved=%t err=%v", id, found, err)
				}
				if !found {
					if record.State.Version != 1 || record.State.Velocity.X != 0 {
						t.Fatalf("oversized cohort changed entity %d: %+v", id, record.State)
					}
					continue
				}
				if revision == 0 {
					revision = record.Revision
				}
				if record.Revision != revision || record.State.Position.X != 2 || record.State.Velocity.X != 2 || record.State.Version != 2 {
					t.Fatalf("entity %d was not started once at the cohort revision: %+v", id, record)
				}
			}
			if revision != 0 {
				assertRosterStamp(t, s, actor.Node, revision)
			}
		})
	}
}

func TestWideWarmVelocityLimitSplitsAtWholePageIncludingStopStamp(t *testing.T) {
	ctx := context.Background()
	s, index, backend, actor, _ := rosterStampFixture(t)
	var inputs []MotionVelocityInput
	for range mesh.WideTickVelocityLimit {
		row, input := createColdVelocityUnit(t, s, actor)
		moving := row.State
		if err := moving.ApplyKinematics(entity.Command{
			Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Commit(ctx, actor, row, Update{State: moving}); err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, input)
	}
	const firstPageStops = 23
	stop := entity.Spec{Kind: "mover", Position: foundation.Vec2{X: stickyBoundaryShape().Bounds.Min.X + .5}, Velocity: foundation.Vec2{X: -1}}
	for range firstPageStops {
		if _, err := s.Create(ctx, actor, stop); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, actor, stop); err != nil {
		t.Fatal(err)
	}
	writer, records := guardedMotionSample(t, s, index, actor, len(inputs)+firstPageStops+1)
	writer.EnableGuardedStops()
	now := time.Now()
	prefix := writer.FittingV2PageGuardedBatch(records, inputs, now, time.Second)
	if prefix != len(records)-1 {
		t.Fatalf("planner split the physical page or omitted a stop stamp: prefix=%d rows=%d", prefix, len(records))
	}
	backend.lastWrites = nil
	if rows, applied, err := writer.TryCommitPageGuardedInputs(ctx, records, inputs, now, time.Second, nil); err != nil || applied ||
		len(rows) != 0 || len(backend.lastWrites) != 0 {
		t.Fatalf("oversized combined transaction reached the backend: rows=%d applied=%t err=%v", len(rows), applied, err)
	}
	rows, applied, err := writer.TryCommitPageGuardedInputs(ctx, records[:prefix], inputs, now, time.Second, nil)
	if err != nil || !applied || len(rows) != prefix || len(backend.lastWrites) != maxMotionOperationsPerList {
		t.Fatalf("whole page did not fit exactly: rows=%d applied=%t writes=%d err=%v", len(rows), applied, len(backend.lastWrites), err)
	}
	revision := rows[0].Revision
	assertRosterStamp(t, s, actor.Node, revision)
	for i, row := range rows {
		if row.Revision != revision {
			t.Fatal("one physical page used multiple revisions")
		}
		if i >= len(inputs) {
			if row.State.Velocity.X != 0 || row.State.Position != stop.Position {
				t.Fatalf("guarded stop had a motion step: %+v", row.State)
			}
			continue
		}
		if value, found, err := backend.Get(ctx, s.receiptKey(row.Authority.Entity, inputs[i].Key.ID)); !found || err != nil ||
			value.Revision != revision || row.State.Position.X != 4 || row.State.Velocity.X != 2 {
			t.Fatalf("warm input lost its original receipt or step: %+v %t %v", row.State, found, err)
		}
	}
	tail, applied, err := writer.TryCommitPageGuarded(ctx, records[prefix:], now, time.Second, nil)
	if err != nil || !applied || len(tail) != 1 || tail[0].Revision <= revision || tail[0].State.Velocity.X != 0 {
		t.Fatalf("independent trailing page failed after the full transaction: %+v %t %v", tail, applied, err)
	}
}

func TestWideWarmVelocityLimitStillRejectsOversizedPageBytes(t *testing.T) {
	ctx := context.Background()
	s, index, backend, actor, _ := rosterStampFixture(t)
	var inputs []MotionVelocityInput
	spec := entity.Spec{Kind: "player", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{
			"health":  {Public: true, Data: []byte("1")},
			"payload": {Data: make([]byte, entity.MaxComponentBytes)},
		}}
	for range mesh.WideTickVelocityLimit {
		row, err := s.Create(ctx, actor, spec)
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, MotionVelocityInput{
			Key:       commandKey("input", "large-page"),
			Command:   entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}},
			Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
		})
	}
	writer, records := guardedMotionSample(t, s, index, actor, len(inputs))
	now := time.Now()
	if fit := writer.FittingV2PageGuardedBatch(records, inputs, now, time.Second); fit != len(records) {
		t.Fatalf("an oversized page must remain one unit for the fallback: fit=%d", fit)
	}
	backend.lastWrites = nil
	updated, applied, err := writer.TryCommitPageGuardedInputs(ctx, records, inputs, now, time.Second, nil)
	if err != nil || applied || len(updated) != 0 || len(backend.lastWrites) != 0 {
		t.Fatalf("page exceeded the byte budget: rows=%d applied=%t writes=%d err=%v", len(updated), applied, len(backend.lastWrites), err)
	}
}
