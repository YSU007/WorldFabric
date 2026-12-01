package authority

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestColdVelocityBatchRefreshesWorkAndSharesReceipts(t *testing.T) {
	ctx := context.Background()
	s, index, backend, actor, _ := rosterStampFixture(t)
	var inputs []MotionVelocityInput
	var rows []Record
	for range 2 {
		row, input := createColdVelocityUnit(t, s, actor)
		rows = append(rows, row)
		inputs = append(inputs, input)
	}
	if _, _, _, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor); err != nil {
		t.Fatal(err)
	}
	top, err := s.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	started, applied, err := s.TryCommitColdVelocities(ctx, actor, "west", top.Revision, inputs)
	if err != nil || !applied || len(started) != 2 || len(backend.lastWrites) != 8 {
		t.Fatalf("cold start did not share one transaction with two markers and one page guard and stamp: applied=%t writes=%d err=%v", applied, len(backend.lastWrites), err)
	}
	revision := started[0].Revision
	assertRosterStamp(t, s, actor.Node, revision)
	for i, row := range started {
		id := row.Authority.Entity
		if row.Revision != revision || row.State.Position != rows[i].State.Position || row.State.Velocity.X != 2 ||
			row.State.Version != rows[i].State.Version+1 || row.State.ViewVersion != rows[i].State.ViewVersion {
			t.Fatalf("cold input integrated an unexpected motion step: %+v", row)
		}
		for _, key := range []string{s.workKey(actor.Node, id), s.motionPages.baseGuardKey(actor.Node, id), s.receiptKey(id, inputs[i].Key.ID)} {
			if value, found, err := backend.Get(ctx, key); !found || err != nil || value.Revision != revision {
				t.Fatalf("key %q did not share cold transaction revision: %+v %t %v", key, value, found, err)
			}
		}
		if _, replayed, err := s.CommitGuardedLocalVelocity(ctx, actor, "west", inputs[i].Key, inputs[i].Command, inputs[i].Condition); err != nil || !replayed {
			t.Fatalf("scalar replay did not find the original command ID %d: %t %v", id, replayed, err)
		}
	}
	sample, _, stats, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
	if err != nil || stats.MarkerRosterStampMisses != 1 || len(sample.Records) != 2 || sample.Records[0].State.Velocity.X != 2 {
		t.Fatalf("cold start retained the old stationary roster: %+v %+v %v", sample, stats, err)
	}
}

func TestColdVelocityBatchDoesNotAdmitTimerMigrationOrFormerMember(t *testing.T) {
	ctx := context.Background()
	s, _, backend, source, target := rosterStampFixture(t)
	timerRow, timerInput := createColdVelocityUnit(t, s, source)
	migrating, migrationInput := createColdVelocityUnit(t, s, source)
	_, detachedInput := createColdVelocityUnit(t, s, source)
	timer := Timer{ID: "future", At: time.Now().Add(time.Hour), Command: entity.Command{Target: timerRow.Authority.Entity, Kind: entity.SetVelocity}}
	if _, err := s.Commit(ctx, source, timerRow, Update{State: timerRow.State, Timers: []Timer{timer}}); err != nil {
		t.Fatal(err)
	}
	request := Migration{ID: OffloadMigrationID("cold-batch"), Target: target, TargetCell: "east", GeometryVersion: 1, Destination: migrating.State}
	if _, err := s.Begin(ctx, source, migrating, request); err != nil {
		t.Fatal(err)
	}
	top, err := s.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reject := func(input MotionVelocityInput) {
		t.Helper()
		backend.lastWrites = nil
		rows, applied, err := s.TryCommitColdVelocities(ctx, source, "west", top.Revision, []MotionVelocityInput{input})
		if len(rows) != 0 || applied || err != nil || len(backend.lastWrites) != 0 {
			t.Fatalf("ineligible target %d reached storage write: %+v %t %v", input.Command.Target, rows, applied, err)
		}
	}
	reject(timerInput)
	reject(migrationInput)
	if err := s.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
	reject(detachedInput)
}

func createColdVelocityUnit(t *testing.T, s *Store, actor mesh.Identity) (Record, MotionVelocityInput) {
	t.Helper()
	record, err := s.Create(context.Background(), actor, entity.Spec{
		Kind: "player", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte("1")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return record, MotionVelocityInput{
		Key:       commandKey("cold-start", "velocity"),
		Command:   entity.Command{Target: record.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}},
		Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
	}
}
