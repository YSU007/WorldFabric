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

func directMotionRequest(t testing.TB, s *Store, source, target mesh.Identity, starts []HandoffBatchStart) mesh.DirectMotionBatchNotice {
	t.Helper()
	topology, err := s.readTopology(context.Background(), s.kv.Get)
	if err != nil {
		t.Fatal(err)
	}
	request := mesh.DirectMotionBatchNotice{
		Source: source, Target: target, TopologyRevision: topology.revision, GeometryVersion: topology.EffectiveGeometryVersion(),
		Cutoff: time.Unix(10_000, 0), Step: time.Second,
		Moves: make([]mesh.DirectMotionMove, len(starts)),
	}
	for i, start := range starts {
		r := start.Expected
		request.Moves[i] = mesh.DirectMotionMove{
			MigrationNotice: mesh.MigrationNotice{Entity: r.Authority.Entity, MigrationID: start.Request.ID},
			Revision:        r.Revision, Epoch: r.Authority.Epoch, Version: r.State.Version, Fence: r.Fencing,
		}
	}
	return request
}

func TestCommitDirectTickHandoffBatchOneCAS(t *testing.T) {
	ctx := context.Background()
	for _, lost := range []bool{false, true} {
		name := "acknowledged"
		if lost {
			name = "lost-ack"
		}
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, err := New(kv, "direct-indexed")
			if err != nil {
				t.Fatal(err)
			}
			index, err := s.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			west, east := testMember("one", "west", "fixture-west"), testMember("two", "east", "fixture-east")
			for _, member := range []mesh.Member{west, east} {
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node)); err != nil {
				t.Fatal(err)
			}
			source, target := memberIdentity(west), memberIdentity(east)
			starts := batchStarts(t, s, source, target, MaxHandoffBatch)
			for i := range starts {
				r := starts[i].Expected
				timer := Timer{ID: "future", At: time.Unix(10_001, 0), Command: entity.Command{
					Target: r.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 14},
				}}
				starts[i].Expected, err = s.Commit(ctx, source, r, Update{State: r.State, Timers: []Timer{timer}})
				if err != nil {
					t.Fatal(err)
				}
			}
			request := directMotionRequest(t, s, source, target, starts)
			kv.batchReads, kv.pointReads, kv.writes = 0, 0, 0
			var revision int64
			kv.after = func(ok bool, rev int64, err error) (bool, int64, error) {
				if !ok || rev <= request.TopologyRevision || err != nil {
					t.Fatalf("expected one successful CAS, got %v, %d, %v", ok, rev, err)
				}
				revision = rev
				if lost {
					return false, 0, authoritykv.ErrResultUnknown
				}
				return ok, rev, err
			}
			err = s.CommitDirectTickHandoffBatch(ctx, target, request)
			if (!lost && err != nil) || (lost && !errors.Is(err, authoritykv.ErrResultUnknown)) {
				t.Fatal(err)
			}
			assertReadCounts(t, kv, 1, 1)
			if err := s.CommitDirectTickHandoffBatch(ctx, target, request); !errors.Is(err, authoritykv.ErrResultUnknown) {
				t.Fatalf("second delivery did not require original outcome: %v", err)
			}
			assertReadCounts(t, kv, 2, 1)

			barrier, found, err := kv.Memory.Get(ctx, s.migrationBarrierKey())
			if err != nil || !found || barrier.Revision != revision {
				t.Fatalf("topology scan barrier: found=%v revision=%d err=%v", found, barrier.Revision, err)
			}
			for _, item := range starts {
				original := item.Expected
				r := storedRecord(t, s, original.Authority.Entity)
				expected := original.State
				if err := expected.ApplyKinematics(original.MotionCommand(topologyBounds, request.Step)); err != nil {
					t.Fatal(err)
				}
				if r.Revision != revision || r.Authority.Epoch != original.Authority.Epoch+1 || identity(r.Authority) != target ||
					r.Fencing == original.Fencing || r.Fencing != r.Migration.TargetFencing ||
					r.Migration.Stage != Committed || r.Migration.TickFinalizeMembers != 0 ||
					!reflect.DeepEqual(r.State, expected) || !sameTimers(r.Timers, original.Timers) {
					t.Fatalf("unexpected final owner or motion for entity %d", original.Authority.Entity)
				}
				stamp, err := s.InspectMigration(ctx, r.Authority.Entity, item.Request.ID)
				if err != nil || stamp.Evidence != MigrationEvidenceTerminal || stamp.Revision != revision ||
					stamp.Metadata == nil || stamp.Metadata.DestinationVersion != expected.Version {
					t.Fatalf("invalid terminal outcome for entity %d: %+v, %v", r.Authority.Entity, stamp, err)
				}
				if _, err := s.Commit(ctx, source, original, Update{State: original.State}); !errors.Is(err, ErrFenced) {
					t.Fatalf("old owner could write after CAS: %v", err)
				}
			}
			for _, spec := range []struct {
				node foundation.NodeID
				want int
			}{{source.Node, 0}, {target.Node, len(starts)}} {
				work, err := index.List(ctx, spec.node, true)
				if err != nil || len(work.Indexed) != spec.want {
					t.Fatalf("node %s has %d work rows, want %d: %v", spec.node, len(work.Indexed), spec.want, err)
				}
			}
		})
	}
}

func TestCommitDirectTickHandoffBatchRejectsStaleOrImpureCohorts(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"revision", "epoch", "fence", "version", "geometry", "topology-revision",
		"target-restart", "duplicate", "due-timer", "wrong-destination", "stamp-reused", "topology-frozen"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			starts := batchStarts(t, s, source, target, 2)
			request := directMotionRequest(t, s, source, target, starts)
			move := &request.Moves[1]
			var update Update
			switch name {
			case "revision":
				move.Revision++
			case "epoch":
				move.Epoch++
			case "fence":
				move.Fence = "older"
			case "version":
				move.Version++
			case "geometry":
				request.GeometryVersion++
			case "topology-revision":
				request.TopologyRevision--
			case "target-restart":
				rejoin := testMember(target.Node, "east", "different-incarnation")
				if err := s.Attach(ctx, rejoin); err != nil {
					t.Fatal(err)
				}
			case "duplicate":
				*move = request.Moves[0]
			case "due-timer":
				r := starts[1].Expected
				update.State = r.State
				update.Timers = []Timer{{
					ID: "due", At: request.Cutoff, Command: entity.Command{Target: r.State.ID, Kind: entity.Despawn},
				}}
			case "wrong-destination":
				request.Step = time.Millisecond
			case "stamp-reused":
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{
					Key: s.migrationKey(move.Entity, move.MigrationID), Data: usedMigrationStamp,
				}}); !ok || err != nil {
					t.Fatal(ok, err)
				}
			case "topology-frozen":
				topology, err := s.Topology(ctx)
				if err != nil {
					t.Fatal(err)
				}
				freeze, err := s.geometryAdmission(topology, &topologyAdmission{ChangeID: "freeze", FrozenCells: []foundation.CellID{"east"}})
				if err != nil {
					t.Fatal(err)
				}
				ok, revision, err := kv.Memory.TransactRevision(ctx, nil, []authoritykv.Write{freeze})
				if !ok || err != nil {
					t.Fatal(ok, err)
				}
				request.TopologyRevision = revision
			}
			if update.State.ID != 0 {
				r, err := s.Commit(ctx, source, starts[1].Expected, update)
				if err != nil {
					t.Fatal(err)
				}
				move.Revision, move.Version = r.Revision, r.State.Version
			}
			kv.writes = 0
			err := s.CommitDirectTickHandoffBatch(ctx, target, request)
			if err == nil || kv.writes != 0 {
				t.Fatalf("ineligible cohort attempted a write: %v, writes=%d", err, kv.writes)
			}
			for _, start := range starts {
				if r := storedRecord(t, s, start.Expected.Authority.Entity); r.Migration != nil || identity(r.Authority) != source {
					t.Fatal("ineligible cohort partially moved")
				}
			}
		})
	}
}

func TestCommitDirectTickHandoffBatchComparesWholeCohort(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"source", "target", "topology", "record", "stamp"} {
		t.Run(name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, source, target := setupTopology(t, kv)
			starts := batchStarts(t, s, source, target, 2)
			request := directMotionRequest(t, s, source, target, starts)
			move := request.Moves[1]
			keys := map[string]string{
				"source": s.memberKey(source.Node), "target": s.memberKey(target.Node), "topology": s.topologyKey(),
				"record": s.recordKey(move.Entity), "stamp": s.migrationKey(move.Entity, move.MigrationID),
			}
			kv.before = func() {
				key := keys[name]
				value, found, err := kv.Memory.Get(ctx, key)
				if err != nil || (name != "stamp" && !found) || (name == "stamp" && found) {
					t.Fatal(found, err)
				}
				if !found {
					value.Data = usedMigrationStamp
				}
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: value.Data}}); !ok || err != nil {
					t.Fatal(ok, err)
				}
			}
			expected := error(ErrConflict)
			if name == "stamp" {
				expected = authoritykv.ErrResultUnknown
			}
			if err := s.CommitDirectTickHandoffBatch(ctx, target, request); !errors.Is(err, expected) {
				t.Fatalf("competing %s change returned %v, want %v", name, err, expected)
			}
			for _, start := range starts {
				if r := storedRecord(t, s, start.Expected.Authority.Entity); r.Migration != nil || identity(r.Authority) != source {
					t.Fatal("failed compare partially moved the cohort")
				}
			}
		})
	}
}

func TestCommitDirectTickReplayAfterReturningToSource(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	starts := batchStarts(t, s, source, target, 1)
	first := directMotionRequest(t, s, source, target, starts)
	if err := s.CommitDirectTickHandoffBatch(ctx, target, first); err != nil {
		t.Fatal(err)
	}
	id := first.Moves[0].Entity
	east := storedRecord(t, s, id)
	state := east.State
	if err := state.ApplyKinematics(entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -10}}); err != nil {
		t.Fatal(err)
	}
	east, err := s.Commit(ctx, target, east, Update{State: state})
	if err != nil {
		t.Fatal(err)
	}
	back := directMotionRequest(t, s, target, source, []HandoffBatchStart{{Expected: east, Request: Migration{ID: "return"}}})
	if err := s.CommitDirectTickHandoffBatch(ctx, source, back); err != nil {
		t.Fatal(err)
	}
	returned := storedRecord(t, s, id)
	kv.writes = 0
	if err := s.CommitDirectTickHandoffBatch(ctx, target, first); !errors.Is(err, authoritykv.ErrResultUnknown) || kv.writes != 0 {
		t.Fatalf("delayed delivery on the returned entity: %v, writes=%d", err, kv.writes)
	}
	checked := storedRecord(t, s, id)
	if identity(checked.Authority) != source || checked.Authority.Epoch != starts[0].Expected.Authority.Epoch+2 ||
		checked.Revision != returned.Revision || checked.State.Position != starts[0].Expected.State.Position ||
		checked.Migration.ID != back.Moves[0].MigrationID {
		t.Fatal("delayed delivery changed the current owner or motion step")
	}
	stamp, err := s.InspectMigration(ctx, id, first.Moves[0].MigrationID)
	if err != nil || stamp.Metadata == nil || stamp.Evidence != MigrationEvidenceTerminal ||
		stamp.Revision >= checked.Revision || stamp.Metadata.Target != target || stamp.Metadata.TargetEpoch != east.Authority.Epoch {
		t.Fatalf("original proof unavailable after a later migration: %+v, %v", stamp, err)
	}
}
