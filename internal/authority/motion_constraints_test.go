package authority

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func testMotionBarrier(x float64) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: x, Y: -1},
		Max: foundation.Vec2{X: x + 0.5, Y: 1},
	}
}

func setupMotionTopology(t *testing.T, kv authoritykv.Store, barriers ...foundation.Bounds) (*Store, mesh.Identity, mesh.Identity) {
	t.Helper()
	s, source, target := setup(t, kv)
	if _, err := s.EnsureTopologyWithMotion(context.Background(), topologyBounds, topologyAssignments(10, source.Node), barriers); err != nil {
		t.Fatal(err)
	}
	return s, source, target
}

func assertMotionTopologyEncoding(t *testing.T, s *Store, want []foundation.Bounds) {
	t.Helper()
	row, found, err := s.kv.Get(context.Background(), s.topologyKey())
	if err != nil || !found {
		t.Fatalf("stored topology record: %v %v", found, err)
	}
	var legacy struct {
		Version uint64 `json:"version"`
	}
	if err := json.Unmarshal(row.Data, &legacy); err != nil {
		t.Fatal(err)
	}
	if (legacy.Version == 0) != (len(want) != 0) {
		t.Fatalf("unexpected legacy version %d: %s", legacy.Version, row.Data)
	}
	live, err := s.Topology(context.Background())
	if err != nil || !slices.Equal(live.MotionBarriers, want) {
		t.Fatalf("stored motions: %+v %v", live, err)
	}
}

func TestMotionTopologyInitAndRestart(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	assignments := topologyAssignments(10, source.Node)
	first, second := testMotionBarrier(4), testMotionBarrier(8)
	request := []foundation.Bounds{second, first}
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("failed initial write: %v %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	want := []foundation.Bounds{first, second}
	if top, err := s.EnsureTopologyWithMotion(ctx, topologyBounds, assignments, request); err != nil ||
		!slices.Equal(top.MotionBarriers, want) {
		t.Fatalf("bootstrap with lost ACK: %+v %v", top, err)
	}
	request[0] = testMotionBarrier(3)
	stale := topologyAssignments(12, source.Node)
	if top, err := s.EnsureTopologyWithMotion(ctx, topologyBounds, stale, []foundation.Bounds{second, first}); err != nil ||
		top.Version != 1 || !slices.Contains(top.Assignments, assignments[0]) || !slices.Equal(top.MotionBarriers, want) {
		t.Fatalf("restart: %+v %v", top, err)
	}
	for _, barriers := range [][]foundation.Bounds{nil, request, {first}} {
		if _, err := s.EnsureTopologyWithMotion(ctx, topologyBounds, assignments, barriers); !errors.Is(err, ErrConflict) ||
			!strings.Contains(err.Error(), "motion barriers differ from durable topology") {
			t.Fatalf("restart with barriers %v: %v", barriers, err)
		}
	}
	assertMotionTopologyEncoding(t, s, want)

	legacy, legacyActor, _ := setupTopology(t, authoritykv.NewMemory())
	assertMotionTopologyEncoding(t, legacy, nil)
	if _, err := legacy.EnsureTopologyWithMotion(ctx, topologyBounds, topologyAssignments(10, legacyActor.Node),
		[]foundation.Bounds{first}); !errors.Is(err, ErrConflict) {
		t.Fatalf("opened existing unconstrained world with new barriers: %v", err)
	}
	assertMotionTopologyEncoding(t, legacy, nil)
}

func TestMotionTopologyUnknownCannotAdoptDifferentRules(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	assignments := topologyAssignments(10, source.Node)
	other := []foundation.Bounds{testMotionBarrier(4)}
	kv.arm(func() {
		if _, err := s.EnsureTopologyWithMotion(ctx, topologyBounds, assignments, other); err != nil {
			t.Fatal(err)
		}
	}, func(ok bool, err error) (bool, error) {
		if ok || err != nil {
			t.Fatalf("racing initial topology did not fence second write: %v %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	if _, err := s.EnsureTopologyWithMotion(ctx, topologyBounds, assignments,
		[]foundation.Bounds{testMotionBarrier(8)}); !errors.Is(err, ErrConflict) {
		t.Fatalf("ambiguous bootstrap accepted other stored rules: %v", err)
	}
	assertMotionTopologyEncoding(t, s, other)
}

func TestMotionTopologyCannotUpgradePreTopologyWorld(t *testing.T) {
	ctx := context.Background()
	s, source, _ := setup(t, authoritykv.NewMemory())
	createAt(t, s, source, 2)
	assignments := topologyAssignments(10, source.Node)
	if _, err := s.EnsureTopologyWithMotion(ctx, topologyBounds, assignments,
		[]foundation.Bounds{testMotionBarrier(4)}); !errors.Is(err, ErrConflict) ||
		!strings.Contains(err.Error(), "motion barriers require a new world") {
		t.Fatalf("pre-topology world accepted barriers: %v", err)
	}
	if _, err := s.Topology(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed bootstrap changed the live topology: %v", err)
	}
	if _, err := s.EnsureTopology(ctx, topologyBounds, assignments); err != nil {
		t.Fatalf("legacy world cannot bootstrap unconstrained: %v", err)
	}
}

func TestMotionTopologyCacheValidatesRulesWhenRevisionIsReused(t *testing.T) {
	ctx := context.Background()
	barrier := testMotionBarrier(4)
	s, _, _ := setupMotionTopology(t, authoritykv.NewMemory(), barrier)
	first, err := s.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := s.topologyAt(ctx)
	if err != nil || unchanged.motion != first.motion {
		t.Fatalf("the exact stored rules were not reused: %v", err)
	}
	first.MotionBarriers[0] = testMotionBarrier(8)
	write, err := s.topologyWrite(first.Topology)
	if err != nil {
		t.Fatal(err)
	}
	oldStart, oldEnd := foundation.Vec2{X: 3}, foundation.Vec2{X: 6}
	reusedRevision, err := s.readTopology(ctx, func(_ context.Context, key string) (authoritykv.Value, bool, error) {
		return authoritykv.Value{Key: key, Data: write.Data, Revision: first.revision}, true, nil
	})
	if err != nil || reusedRevision.motion == first.motion || reusedRevision.motion.Blocks(oldStart, oldEnd) ||
		!first.motion.Blocks(oldStart, oldEnd) {
		t.Fatalf("a reused revision or caller edit confused rule proof: %v", err)
	}
}

func TestMotionTopologyRejectsFlatRulesAndInvalidEnvelope(t *testing.T) {
	ctx := context.Background()
	barrier := testMotionBarrier(4)
	for _, name := range []string{"flat", "mixed", "empty", "noncanonical", "outside"} {
		t.Run(name, func(t *testing.T) {
			kv := authoritykv.NewMemory()
			s, source, _ := setup(t, kv)
			base := topologyRecord{Topology: mesh.Topology{
				Version: 1, Bounds: topologyBounds, Assignments: topologyAssignments(10, source.Node),
				MotionBarriers: []foundation.Bounds{barrier},
			}}
			var spec any = kinematicTopologyRecord{Topology: base}
			switch name {
			case "flat":
				spec = base
			case "mixed":
				spec = struct {
					topologyRecord
					kinematicTopologyRecord
				}{base, kinematicTopologyRecord{Topology: base}}
			case "empty":
				base.MotionBarriers = nil
				spec = kinematicTopologyRecord{Topology: base}
			case "noncanonical":
				base.MotionBarriers = []foundation.Bounds{testMotionBarrier(8), barrier}
				spec = kinematicTopologyRecord{Topology: base}
			case "outside":
				base.MotionBarriers = []foundation.Bounds{testMotionBarrier(100)}
				spec = kinematicTopologyRecord{Topology: base}
			}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: s.topologyKey(), Data: raw}}); err != nil || !ok {
				t.Fatalf("install invalid fixture: %v %v", ok, err)
			}
			if _, err := s.Topology(ctx); err == nil {
				t.Fatal("invalid snapshot was accepted")
			}
			if _, err := s.PrepareMotion(ctx, source); err == nil {
				t.Fatal("invalid snapshot admitted a writer")
			}
		})
	}
}

func TestMotionBarriersFenceLocalAndCrossCellTick(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, target := setupMotionTopology(t, kv, testMotionBarrier(2.25))
	blocked := createMover(t, s, source, 2)
	clear, err := s.Create(ctx, source, entity.Spec{
		Kind: "clear", Position: foundation.Vec2{X: 2, Y: 3}, Velocity: foundation.Vec2{X: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(10_000, 0)
	request := TickHandoffBatch{TargetNode: target.Node, TargetCell: "east", GeometryVersion: 1,
		Cutoff: now, Step: 10 * time.Second,
		Moves: []HandoffRef{{Entity: blocked.Authority.Entity, ID: "blocked-step"}}}
	if prepared, err := s.BeginTickHandoffBatch(ctx, source, request); !errors.Is(err, ErrHandoffBatchLimit) || len(prepared.Included) != 0 {
		t.Fatalf("prepared blocked crossover: %+v %v", prepared, err)
	}
	for _, key := range []string{s.migrationKey(blocked.Authority.Entity, "blocked-step"), s.migrationBarrierKey()} {
		if _, found, err := kv.Get(ctx, key); err != nil || found {
			t.Fatalf("blocked crossover changed %s: %v %v", key, found, err)
		}
	}
	if latest := storedRecord(t, s, blocked.Authority.Entity); !reflect.DeepEqual(latest, blocked) {
		t.Fatalf("blocked handoff changed canonical record: %+v", latest)
	}
	request.Step = time.Second
	request.Moves = []HandoffRef{{Entity: clear.Authority.Entity, ID: "clear-step"}}
	if prepared, err := s.BeginTickHandoffBatch(ctx, source, request); err != nil || !slices.Equal(prepared.Included, []int{0}) {
		t.Fatalf("clear crossover did not prepare: %+v %v", prepared, err)
	}
	if latest := storedRecord(t, s, clear.Authority.Entity); latest.Migration == nil ||
		latest.Migration.Destination.Position != (foundation.Vec2{X: 12, Y: 3}) {
		t.Fatalf("clear crossover computed unexpected destination: %+v", latest)
	}

	rows, err := s.ListTick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	projection, writer, err := s.PrepareMotionWithTopology(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	projection.Topology.MotionBarriers[0] = testMotionBarrier(8)
	index := slices.IndexFunc(rows, func(row Record) bool { return row.Authority == blocked.Authority })
	if index == -1 {
		t.Fatal("moving entity missing from inventory")
	}
	row := rows[index]
	if !writer.Accepts(row, now, time.Second) {
		t.Fatal("barrier stop was excluded from local motion")
	}
	updated, err := writer.Commit(ctx, []Record{row}, now, time.Second)
	if err != nil || len(updated) != 1 {
		t.Fatalf("local stop: %+v %v", updated, err)
	}
	after := updated[0]
	if after.State.Position != blocked.State.Position || after.State.Velocity != (foundation.Vec2{}) ||
		after.State.Version != blocked.State.Version+1 || after.State.ViewVersion != blocked.State.ViewVersion ||
		after.Authority != blocked.Authority || after.Fencing != blocked.Fencing ||
		after.Revision <= blocked.Revision || !reflect.DeepEqual(after, storedRecord(t, s, blocked.Authority.Entity)) {
		t.Fatalf("collision stop altered public state or authority: %+v", after)
	}
}

func TestMotionTopologySurvivesGeometryAndStandbyTransitions(t *testing.T) {
	ctx := context.Background()
	barriers := []foundation.Bounds{testMotionBarrier(4)}
	t.Run("atomic and staged geometry", func(t *testing.T) {
		kv := &geometryCrashKV{Memory: authoritykv.NewMemory()}
		s, source, _ := setupMotionTopology(t, kv, barriers...)
		openWorkIndex(t, s)
		plan := mesh.TopologyPlan{ID: "atomic-shape", ExpectedVersion: 1, Assignments: topologyAssignments(9, source.Node)}
		top, err := s.ApplyTopology(ctx, plan)
		if err != nil || top.Version != 2 || !slices.Equal(top.MotionBarriers, barriers) {
			t.Fatalf("atomic geometry: %+v %v", top, err)
		}
		assertMotionTopologyEncoding(t, s, barriers)
		createAt(t, s, source, 8)
		kv.progressKey, kv.dropStage = s.geometryKey(), true
		staged := mesh.TopologyPlan{ID: "staged-shape", ExpectedVersion: 2, Assignments: topologyAssignments(7, source.Node), Staged: true}
		if _, err := s.ApplyTopology(ctx, staged); !errors.Is(err, authoritykv.ErrResultUnknown) {
			t.Fatalf("expected staged intermission: %v", err)
		}
		frozen, err := s.TopologyState(ctx)
		if err != nil || !slices.Contains(frozen.FrozenCells, foundation.CellID("west")) {
			t.Fatalf("missing admission fence: %+v %v", frozen, err)
		}
		assertMotionTopologyEncoding(t, s, barriers)
		top, resumed, err := s.ResumeTopology(ctx)
		if err != nil || !resumed || top.Version != 3 || !slices.Equal(top.MotionBarriers, barriers) {
			t.Fatalf("staged geometry publication: %+v %v %v", top, resumed, err)
		}
		assertMotionTopologyEncoding(t, s, barriers)
		if replay, err := s.ApplyTopology(ctx, plan); err != nil || replay.Version != 2 ||
			!slices.Equal(replay.MotionBarriers, barriers) {
			t.Fatalf("atomic geometry receipt: %+v %v", replay, err)
		}
	})
	t.Run("standby", func(t *testing.T) {
		kv := &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
		s, source, _ := setupMotionTopology(t, kv, barriers...)
		spare := testMember("spare", "west", "spare-boot")
		if err := s.Attach(ctx, spare); err != nil {
			t.Fatal(err)
		}
		kv.leasedReplacement = s.memberKey(spare.Node)
		mover := createMover(t, s, source, 3.5)
		loseGeometryTestMember(t, s, kv, source)
		plan := mesh.TopologyPlan{ID: "same-geometry", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
		top, err := s.ApplyFailover(ctx, plan, source.Node, memberIdentity(spare))
		if err != nil || top.Version != 2 || top.EffectiveGeometryVersion() != 1 || !slices.Equal(top.MotionBarriers, barriers) {
			t.Fatalf("standby publication: %+v %v", top, err)
		}
		assertMotionTopologyEncoding(t, s, barriers)
		writer, rows := motionRows(t, s, memberIdentity(spare))
		after, err := writer.Commit(ctx, rows, time.Unix(10_000, 0), time.Second)
		if err != nil || len(after) != 1 || after[0].Authority.Epoch != mover.Authority.Epoch+1 ||
			after[0].State.Position != mover.State.Position || after[0].State.Velocity != (foundation.Vec2{}) {
			t.Fatalf("recovered owner did not retain motion barrier: %+v %v", after, err)
		}
	})
}
