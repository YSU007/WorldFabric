package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestGuardedV2StopUsesLatestPositionTimerAndSameCohort(t *testing.T) {
	for _, outcome := range []string{"acknowledged", "compare-rejected", "unknown"} {
		t.Run(outcome, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor, _ := rosterStampFixture(t)
			first, err := store.Create(ctx, actor, entity.Spec{Kind: "mover",
				Position: foundation.Vec2{X: 1.5}, Velocity: foundation.Vec2{X: -1}})
			if err != nil {
				t.Fatal(err)
			}
			id := first.Authority.Entity
			now := time.Now().UTC()
			timer := Timer{ID: "later", At: now.Add(time.Hour),
				Command: entity.Command{Target: id, Kind: entity.SetVelocity}}
			if _, err := store.Commit(ctx, actor, first, Update{State: first.State, Timers: []Timer{timer}}); err != nil {
				t.Fatal(err)
			}
			sibling := createMover(t, store, actor, 2)
			snapshot := func() (*MotionWriter, []Record) {
				t.Helper()
				rows, topology, _, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
				if err != nil || topology == nil || len(rows.Records) != 2 {
					t.Fatalf("sample rows=%d error=%v", len(rows.Records), err)
				}
				_, writer, err := topology.Topology(ctx, true)
				if err != nil || writer == nil {
					t.Fatalf("motion writer: %v", err)
				}
				return writer, rows.Records
			}
			writer, rows := snapshot()
			moved, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil)
			if err != nil || !applied || len(moved) != 2 || moved[0].State.Position.X != .5 {
				t.Fatalf("initial position overlay: %+v applied=%t error=%v", moved, applied, err)
			}
			writer, rows = snapshot()
			if !writer.Accepts(rows[0], now, time.Second) {
				t.Fatal("boundary stop was excluded from ordinary motion")
			}
			if _, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); err != nil || applied {
				t.Fatalf("control allowed old guarded Stop: applied=%t error=%v", applied, err)
			}
			writer.EnableGuardedStops()
			guardKey := store.motionPages.baseGuardKey(actor.Node, id)
			switch outcome {
			case "compare-rejected":
				ok, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: guardKey, Data: []byte{1}}})
				if err != nil || !ok {
					t.Fatalf("concurrent guard update: %t %v", ok, err)
				}
			case "unknown":
				backend.loseStampedWrite = true
			}
			updated, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil)
			stopped, stepped := storedRecord(t, store, id), storedRecord(t, store, sibling.Authority.Entity)
			if outcome == "compare-rejected" {
				if err != nil || applied || !reflect.DeepEqual(stopped, moved[0]) || !reflect.DeepEqual(stepped, moved[1]) {
					t.Fatalf("guard rejection consumed a row: %t %v", applied, err)
				}
				assertRosterStamp(t, store, actor.Node, sibling.Revision)
				return
			}
			if outcome == "unknown" {
				if !errors.Is(err, authoritykv.ErrResultUnknown) || applied || len(updated) != 0 {
					t.Fatalf("lost acknowledgement permitted fallback: %t %v", applied, err)
				}
			} else if err != nil || !applied || len(updated) != 2 {
				t.Fatalf("rejected combined stop and sibling move: %t %v", applied, err)
			}
			if stopped.State.Position.X != .5 || stopped.State.Velocity != (foundation.Vec2{}) ||
				stopped.State.Version != moved[0].State.Version+1 || stopped.State.ViewVersion != moved[0].State.ViewVersion ||
				!reflect.DeepEqual(stopped.Timers, moved[0].Timers) || stepped.State.Position.X != 4 ||
				stepped.State.Version != moved[1].State.Version+1 || stopped.Revision != stepped.Revision {
				t.Fatalf("stop lost latest position, timer or sibling step: stop=%+v move=%+v", stopped, stepped)
			}
			for _, key := range []string{guardKey, store.workKey(actor.Node, id),
				store.motionPages.physicalRecordKey(store.recordKey(id)), store.motionPages.pageKey(actor.Node, id)} {
				raw, ok, err := backend.Get(ctx, key)
				if err != nil || !ok || raw.Revision != stopped.Revision {
					t.Fatalf("transaction witness %q: %+v %v", key, raw, err)
				}
			}
			assertRosterStamp(t, store, actor.Node, stopped.Revision)
		})
	}
}
