package authority

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type observedWorkKV struct {
	*authoritykv.Memory
	indexReads    int
	rowReads      int
	changedReads  int
	beforeChanged func()
	afterIndex    func()
	beforeExact   func()
	before        func()
	after         func(bool, error) (bool, error)
}

func (k *observedWorkKV) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	k.indexReads++
	values, revision, err := k.Memory.ListRevision(ctx, prefix)
	if hook := k.afterIndex; hook != nil {
		k.afterIndex = nil
		hook()
	}
	return values, revision, err
}

func (k *observedWorkKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	k.rowReads += len(keys)
	if hook := k.beforeExact; hook != nil {
		k.beforeExact = nil
		hook()
	}
	return k.Memory.GetMany(ctx, keys)
}

func (k *observedWorkKV) GetManyAfter(ctx context.Context, keys []string, after int64) ([]authoritykv.Value, int64, error) {
	k.changedReads += len(keys)
	if hook := k.beforeChanged; hook != nil {
		k.beforeChanged = nil
		hook()
	}
	return k.Memory.GetManyAfter(ctx, keys, after)
}

func (k *observedWorkKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	before, after := k.before, k.after
	k.before, k.after = nil, nil
	if before != nil {
		before()
	}
	ok, err := k.Memory.Transact(ctx, checks, writes)
	if after != nil {
		return after(ok, err)
	}
	return ok, err
}

func openWorkIndex(t *testing.T, s *Store) *WorkIndex {
	t.Helper()
	index, err := s.EnsureWorkIndex(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func wantWork(t *testing.T, w *WorkIndex, node foundation.NodeID, want ...foundation.EntityID) WorkSnapshot {
	t.Helper()
	snapshot, err := w.List(context.Background(), node, true)
	if err != nil || snapshot.Revision <= 0 || !slices.Equal(snapshot.Indexed, want) || len(snapshot.Records) != len(want) {
		t.Fatalf("%s indexed %v at %d, want %v: %v", node, snapshot.Indexed, snapshot.Revision, want, err)
	}
	for i, r := range snapshot.Records {
		if r.Authority.Entity != want[i] {
			t.Fatalf("unexpected row %+v", r)
		}
	}
	return snapshot
}

func TestWorkIndexReadsOnlyTheWorkerCohortAndPreservesTimers(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	index := openWorkIndex(t, s)
	local := createAt(t, s, source, 2)
	local = addTimer(t, s, source, local)
	for range 60 {
		createAt(t, s, target, 12)
	}
	kv.indexReads, kv.rowReads = 0, 0
	loaded := wantWork(t, index, source.Node, local.Authority.Entity)
	if kv.indexReads != 1 || kv.rowReads != 1 || !reflect.DeepEqual(local.Timers, loaded.Records[0].Timers) {
		t.Fatalf("reads %d/%d, loaded %+v", kv.indexReads, kv.rowReads, loaded)
	}
	before := loaded.Revision
	deleted, err := s.Commit(ctx, source, local, Update{State: local.State, Deleted: true})
	if err != nil {
		t.Fatal(err)
	}
	empty := wantWork(t, index, source.Node)
	if empty.Revision < deleted.Revision || before >= empty.Revision {
		t.Fatalf("negative evidence is not a sufficiently new snapshot: before=%d after=%d delete=%d", before, empty.Revision, deleted.Revision)
	}
	all, err := s.List(ctx)
	if err != nil || len(all) != 61 || !all[0].Deleted {
		t.Fatalf("canonical list no longer contains all records and tombstones: %d, %v", len(all), err)
	}
}

func TestWorkIndexTracksReadyTransferAndRecovery(t *testing.T) {
	cases := []struct {
		name   string
		commit bool
	}{{"source-recovery", false}, {"commit", true}}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			s, source, target := setupTopology(t, authoritykv.NewMemory())
			index := openWorkIndex(t, s)
			record := createAt(t, s, source, 2)
			record = addTimer(t, s, source, record)
			id := record.Authority.Entity
			intent := Migration{ID: "handoff", Target: target, TargetCell: "east", GeometryVersion: 1, Destination: moving(record.State, 12)}
			if _, err := s.Begin(ctx, source, record, intent); err != nil {
				t.Fatal(err)
			}
			for _, stage := range []Stage{Frozen, Transferring} {
				if _, err := s.Advance(ctx, source, id, intent.ID, stage); err != nil {
					t.Fatal(err)
				}
				wantWork(t, index, source.Node, id)
				wantWork(t, index, target.Node)
			}
			if _, err := s.Advance(ctx, target, id, intent.ID, TargetReady); err != nil {
				t.Fatal(err)
			}
			wantWork(t, index, source.Node, id)
			wantWork(t, index, target.Node, id)
			if test.commit {
				for _, stage := range []Stage{Committing, Committed} {
					if _, err := s.Advance(ctx, source, id, intent.ID, stage); err != nil {
						t.Fatal(err)
					}
				}
				wantWork(t, index, source.Node)
				got := wantWork(t, index, target.Node, id).Records[0]
				if got.Authority.Node != target.Node || got.Authority.Epoch != 2 || !reflect.DeepEqual(got.Timers, record.Timers) {
					t.Fatalf("commit lost handed-off state or timer: %+v", got)
				}
			} else {
				member := testMember(source.Node, "west", "new-incarnation")
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
				wantWork(t, index, source.Node, id) // Boot sees the old incarnation.
				if _, err := s.Recover(ctx, memberIdentity(member), id); err != nil {
					t.Fatal(err)
				}
				wantWork(t, index, target.Node)
				got := wantWork(t, index, source.Node, id).Records[0]
				if got.Authority.Incarnation != member.Incarnation || got.Migration.Stage != Aborted || !reflect.DeepEqual(got.Timers, record.Timers) {
					t.Fatalf("recovery lost ownership or timer: %+v", got)
				}
			}
		})
	}
}

func TestWorkIndexBackfillsLegacyRowsAndResumesAfterLostAcknowledgement(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	a, b := createAt(t, s, source, 2), createAt(t, s, target, 12)
	old := []foundation.EntityID{a.Authority.Entity, b.Authority.Entity}
	deletes := []authoritykv.Write{
		{Key: s.workKey(source.Node, old[0]), Delete: true},
		{Key: s.workKey(target.Node, old[1]), Delete: true},
	}
	if done, err := kv.Transact(ctx, nil, deletes); !done || err != nil {
		t.Fatal(done, err)
	}
	kv.after = func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	}
	if _, err := s.EnsureWorkIndex(ctx); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown backfill = %v", err)
	}
	if _, phase, err := s.workSchema(ctx); phase != 0 || err != nil {
		t.Fatalf("early work schema: %v %v", phase, err)
	}
	index := openWorkIndex(t, s)
	wantWork(t, index, source.Node, old[0])
	wantWork(t, index, target.Node, old[1])
}

func TestWorkIndexBackfillRechecksAChangedRow(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	entity := createAt(t, s, source, 8)
	if done, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: s.workKey(source.Node, entity.Authority.Entity), Delete: true}}); !done || err != nil {
		t.Fatal(done, err)
	}
	kv.before = func() {
		if _, err := s.ApplyTopology(ctx, mesh.TopologyPlan{
			ID: "cross", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node),
		}); err != nil {
			t.Fatal(err)
		}
	}
	index := openWorkIndex(t, s)
	wantWork(t, index, source.Node)
	got := wantWork(t, index, target.Node, entity.Authority.Entity).Records[0]
	if got.Authority.Epoch != 2 {
		t.Fatalf("wrong epoch after concurrent topology shift: %+v", got)
	}
}

func TestWorkIndexStillSuppliesMotionProvenance(t *testing.T) {
	ctx := context.Background()
	s, source, _ := setupTopology(t, authoritykv.NewMemory())
	record, err := s.Create(ctx, source, entity.Spec{
		Kind: "mobile", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	work := wantWork(t, openWorkIndex(t, s), source.Node, record.Authority.Entity)
	writer, err := s.PrepareMotion(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	next, err := writer.Commit(ctx, work.Records, time.Now(), time.Second)
	if err != nil || len(next) != 1 || next[0].State.Position.X != 3 {
		t.Fatalf("motion with scoped scan = %+v %v", next, err)
	}
}

func TestWorkIndexPublicationRacesLegacyAdmission(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, _, _ := setupTopology(t, kv)
	newMember := testMember("standby", "west", "legacy-boot")
	kv.before = func() { openWorkIndex(t, s) }
	if err := s.AttachWithLegacyScan(ctx, newMember, 0); !errors.Is(err, ErrWorkIndexRequired) {
		t.Fatalf("legacy admission crossed marker publication: %v", err)
	}
	members, err := s.Members(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if member.Node == newMember.Node {
			t.Fatal("legacy member was admitted while enabling the index")
		}
	}
}
