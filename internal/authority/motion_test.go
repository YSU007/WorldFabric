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
	"distributed_world_engine/protocol/mesh"
)

func createMover(t *testing.T, s *Store, actor mesh.Identity, x float64) Record {
	t.Helper()
	record, err := s.Create(context.Background(), actor, entity.Spec{
		Kind: "mover", Position: foundation.Vec2{X: x}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{
			"public":  {Data: []byte("position tag"), Public: true},
			"private": {Data: []byte("secret data")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func motionRows(t *testing.T, s *Store, actor mesh.Identity) (*MotionWriter, []Record) {
	t.Helper()
	ctx := context.Background()
	list, err := s.ListTick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := s.PrepareMotion(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	return writer, list
}

func TestMotionBatchUsesImmutableInputAndKeepsTimersAndReceipts(t *testing.T) {
	ctx := context.Background()
	store, source, _ := setupTopology(t, authoritykv.NewMemory())
	before := createMover(t, store, source, 2)
	second := createMover(t, store, source, 4)
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	timer := Timer{ID: "pending", At: now.Add(time.Hour), Command: entity.Command{
		Target: before.Authority.Entity, Kind: entity.MoveAndSetComponent, Vector: foundation.Vec2{X: 3},
		Key: "arrival", Component: entity.Component{Data: []byte("timer payload"), Public: true},
	}}
	receipt := commandKey("applied", "original")
	before, err := store.Commit(ctx, source, before, Update{State: before.State, Timers: []Timer{timer}, Key: &receipt})
	if err != nil {
		t.Fatal(err)
	}
	writer, rows := motionRows(t, store, source)
	fixture := []Record{before, second}
	if len(rows) != len(fixture) || !writer.Accepts(rows[0], now, time.Second) {
		t.Fatalf("bad cohort: %+v", rows)
	}
	if writer.Accepts(rows[0], timer.At, time.Second) {
		t.Fatal("due timer entered the motion batch")
	}

	// None of these mutable fields is used to build the write.
	rows[0].State.Components["private"].Data[0] = 'X'
	rows[0].State.Velocity.X = 99
	rows[0].Timers[0].At = now
	rows[0].Timers[0].Command.Vector.X = 8
	rows[0].Timers[0].Command.Component.Data[0] = 'X'
	updated, err := writer.Commit(ctx, rows, now, time.Second)
	if err != nil || len(updated) != len(fixture) || updated[0].Revision != updated[1].Revision {
		t.Fatalf("commit = %+v, %v", updated, err)
	}
	for i, written := range updated {
		old := fixture[i]
		canonical := storedRecord(t, store, written.Authority.Entity)
		if !reflect.DeepEqual(written, canonical) || written.Revision <= old.Revision {
			t.Fatalf("acknowledgement differs from storage: %+v vs %+v", written, canonical)
		}
		if canonical.State.Position.X != old.State.Position.X+1 ||
			canonical.State.Version != old.State.Version+1 || canonical.State.ViewVersion != old.State.ViewVersion+1 ||
			canonical.Authority != old.Authority || canonical.Fencing != old.Fencing ||
			!reflect.DeepEqual(canonical.Timers, old.Timers) || !reflect.DeepEqual(canonical.State.Components, old.State.Components) {
			t.Fatalf("unexpected motion side effect: before=%+v after=%+v", old, canonical)
		}
	}
	if found, err := store.LookupReceipt(ctx, before.Authority.Entity, receipt); err != nil || !found {
		t.Fatalf("existing receipt found=%v error=%v", found, err)
	}
	if _, err := writer.Commit(ctx, rows, now, time.Second); !errors.Is(err, ErrConflict) {
		t.Fatalf("old tick could replay: %v", err)
	}
}

func TestMotionBatchCannotForgeAuthorityOrCrossCell(t *testing.T) {
	ctx := context.Background()
	store, source, target := setupTopology(t, authoritykv.NewMemory())
	crossing := createMover(t, store, source, 9.25)
	foreign := createMover(t, store, target, 12)
	writer, rows := motionRows(t, store, source)
	now := time.Now()
	if writer.Accepts(rows[0], now, time.Second) || writer.Accepts(rows[1], now, time.Second) {
		t.Fatalf("accepted crossing or foreign entity: %+v", rows)
	}
	forged := rows[1]
	forged.Authority.Node, forged.Authority.Cell, forged.Authority.Incarnation = source.Node, crossing.Authority.Cell, source.Incarnation
	forged.State.Position.X = 3
	for _, input := range [][]Record{{foreign}, {forged}, {rows[0]}, {rows[1]}} {
		if _, err := writer.Commit(ctx, input, now, time.Second); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("accepted unauthorized row: %v", err)
		}
	}
	if got := storedRecord(t, store, foreign.Authority.Entity); !reflect.DeepEqual(got, foreign) {
		t.Fatalf("foreign entity was mutated: %+v", got)
	}
}

func TestMotionWriterKeepsFenceWhenSampleTopologyChanges(t *testing.T) {
	ctx := context.Background()
	store, source, _ := setupTopology(t, authoritykv.NewMemory())
	local := createMover(t, store, source, 2)
	createMover(t, store, source, 9.25)
	rows, err := store.ListTick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	top, writer, err := store.PrepareMotionWithTopology(ctx, source)
	if err != nil || writer == nil || writer.TopologyRevision() != top.Revision {
		t.Fatalf("motion writer and sample topology disagreed: %+v, %v", top, err)
	}
	for i := range top.Topology.Assignments {
		top.Topology.Assignments[i].Bounds = top.Topology.Bounds
	}
	top.Topology.Bounds = foundation.Bounds{}
	top.Revision++
	now := time.Now()
	if writer.Accepts(rows[1], now, time.Second) {
		t.Fatal("mutable sample topology widened the writer's authority")
	}
	results, err := writer.Commit(ctx, rows[:1], now, time.Second)
	if err != nil || len(results) != 1 || results[0].State.Position.X != local.State.Position.X+1 {
		t.Fatalf("mutable sample topology changed the fenced motion: %+v, %v", results, err)
	}
}

func TestMotionBatchCompetingRecordAndSharedFencesAreAtomic(t *testing.T) {
	for _, kind := range []string{"entity", "member", "topology"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			kv := &testKV{Store: authoritykv.NewMemory()}
			store, source, _ := setupTopology(t, kv)
			a := createMover(t, store, source, 2)
			b := createMover(t, store, source, 4)
			writer, rows := motionRows(t, store, source)
			now := time.Now()
			kv.arm(func() {
				switch kind {
				case "entity":
					state := moving(a.State, 3)
					var err error
					a, err = store.Commit(ctx, source, a, Update{State: state})
					if err != nil {
						t.Fatal(err)
					}
				case "member":
					if err := store.Attach(ctx, testMember("one", "west", "boot-replacement")); err != nil {
						t.Fatal(err)
					}
				case "topology":
					if _, err := store.ApplyTopology(ctx, mesh.TopologyPlan{
						ID: "shrink", ExpectedVersion: 1, Assignments: topologyAssignments(8, source.Node),
					}); err != nil {
						t.Fatal(err)
					}
				}
			}, nil)

			expectedErr := ErrFenced
			if kind == "entity" {
				expectedErr = ErrConflict
			}
			if updated, err := writer.Commit(ctx, rows, now, time.Second); !errors.Is(err, expectedErr) || len(updated) != 0 {
				t.Fatalf("commit with lost fence %s = %+v %v", kind, updated, err)
			}
			for _, original := range []Record{a, b} {
				if now := storedRecord(t, store, original.Authority.Entity); !reflect.DeepEqual(original, now) {
					t.Fatalf("partial commit: before=%+v after=%+v", original, now)
				}
			}
		})
	}
}

func TestMotionAtWorldEdgeStopsWithoutPublicBump(t *testing.T) {
	ctx := context.Background()
	store, _, target := setupTopology(t, authoritykv.NewMemory())
	before := createMover(t, store, target, 19.5)
	writer, rows := motionRows(t, store, target)
	updated, err := writer.Commit(ctx, rows, time.Now(), time.Second)
	if err != nil || len(updated) != 1 {
		t.Fatalf("world edge update failed: %v", err)
	}
	after := updated[0]
	if after.State.Position != before.State.Position || after.State.Velocity != (foundation.Vec2{}) ||
		after.State.Version != before.State.Version+1 || after.State.ViewVersion != before.State.ViewVersion {
		t.Fatalf("world-edge motion was not a private velocity stop: %+v", after)
	}
}

func TestMotionBatchRejectsCountAndSizeWithoutWriting(t *testing.T) {
	if MaxMotionBatch != mesh.MaxDurableMotionBatchSize {
		t.Fatalf("authority maximum %d disagrees with configuration maximum %d", MaxMotionBatch, mesh.MaxDurableMotionBatchSize)
	}
	ctx := context.Background()
	store, source, _ := setupTopology(t, authoritykv.NewMemory())
	for range 9 {
		if _, err := store.Create(ctx, source, entity.Spec{
			Kind: "large", Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{"blob": {Data: make([]byte, entity.MaxComponentBytes)}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	writer, rows := motionRows(t, store, source)
	if _, err := writer.Commit(ctx, make([]Record, MaxMotionBatch+1), time.Now(), time.Second); !errors.Is(err, ErrMotionLimit) {
		t.Fatalf("over-count batch = %v", err)
	}
	if _, err := writer.Commit(ctx, rows, time.Now(), time.Second); !errors.Is(err, ErrMotionLimit) {
		t.Fatalf("over-size batch = %v", err)
	}
	for _, original := range rows {
		got := storedRecord(t, store, original.Authority.Entity)
		if got.Revision != original.Revision {
			t.Fatalf("a failed batch modified %+v", got)
		}
	}
}

func TestMotionBatchRejectsFrozenRows(t *testing.T) {
	ctx := context.Background()
	store, source, target := setupTopology(t, authoritykv.NewMemory())
	active := createMover(t, store, source, 2)
	if _, err := store.Begin(ctx, source, active, Migration{
		ID: "frozen-source", Target: target, TargetCell: "east", GeometryVersion: 1, Destination: moving(active.State, 12),
	}); err != nil {
		t.Fatal(err)
	}
	writer, rows := motionRows(t, store, source)
	now := time.Now()
	if writer.Accepts(rows[0], now, time.Second) {
		t.Fatal("entity in migration accepted")
	}
	if _, err := writer.Commit(ctx, rows, now, time.Second); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("migration in motion transaction: %v", err)
	}
	if got := storedRecord(t, store, active.Authority.Entity); got.State.Position != active.State.Position || got.Migration == nil {
		t.Fatalf("frozen state changed: %+v", got)
	}
}

func TestMotionCanonicalProvenanceDetachesMigrationAndAcknowledgement(t *testing.T) {
	ctx := context.Background()
	store, source, target := setupTopology(t, authoritykv.NewMemory())
	start := createMover(t, store, source, 2)
	id := start.Authority.Entity
	now := time.Now().UTC()
	key := commandKey("transfer", "intent")
	effect := entity.Command{Target: id, Kind: entity.SetComponent, Key: "transfer", Component: entity.Component{Data: []byte("effect")}}
	timers := []Timer{{ID: "pending", At: now.Add(time.Hour), Command: effect}}
	proposed, err := store.Begin(ctx, source, start, Migration{
		ID: "past-transfer", Target: target, TargetCell: "east", GeometryVersion: 1,
		Destination: moving(start.State, 12), Key: &key, Effect: &effect, Timers: timers,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed} {
		actor := source
		if stage == TargetReady {
			actor = target
		}
		proposed, err = store.AdvanceFrom(ctx, actor, proposed, stage)
		if err != nil {
			t.Fatalf("stage %s: %v", stage, err)
		}
	}
	writer, rows := motionRows(t, store, target)
	if len(rows) != 1 || !writer.Accepts(rows[0], now, time.Second) {
		t.Fatalf("unexpected motion rows: %+v", rows)
	}
	arbitrary := func(row Record) {
		row.State.Components["public"].Data[0] = '*'
		row.Timers[0].Command.Component.Data[0] = '*'
		row.Migration.Destination.Components["public"].Data[0] = '*'
		row.Migration.Timers[0].Command.Component.Data[0] = '*'
		row.Migration.Effect.Component.Data[0] = '*'
		row.Migration.Key.Digest = "invalid"
	}
	arbitrary(rows[0])
	updated, err := writer.Commit(ctx, rows, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	latest := storedRecord(t, store, id)
	if !reflect.DeepEqual(latest, updated[0]) ||
		!reflect.DeepEqual(latest.Migration, proposed.Migration) ||
		!reflect.DeepEqual(latest.Timers, proposed.Timers) ||
		!reflect.DeepEqual(latest.State.Components, proposed.State.Components) {
		t.Fatal("the sampled mutable copy contaminated canonical state")
	}
	arbitrary(updated[0])
	reprepared, _, err := writer.prepare(rows[0], now, time.Second)
	if err != nil || !reflect.DeepEqual(reprepared.Migration, proposed.Migration) ||
		!reflect.DeepEqual(reprepared.Timers, proposed.Timers) ||
		!reflect.DeepEqual(reprepared.State.Components, proposed.State.Components) {
		t.Fatalf("the mutable acknowledgement contaminated motion provenance: %v", err)
	}
}
