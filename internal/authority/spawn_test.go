package authority

import (
	"context"
	"errors"
	"maps"
	"math"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestCreateKeyedCommitsReceiptWithEntitySequenceAndWork(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, target := setupTopology(t, kv)
	key := SpawnKey{Scope: "player-gateway", ID: "join-1"}
	spec := entity.Spec{Kind: "player", Position: foundation.Vec2{X: 8}}
	created, replayed, err := s.CreateKeyed(ctx, source, key, spec)
	if err != nil || replayed || created.Authority.Entity == 0 {
		t.Fatalf("create keyed: entity=%d replay=%t err=%v", created.Authority.Entity, replayed, err)
	}
	id := created.Authority.Entity
	operation, _, err := s.prepareSpawn(key, spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{s.nextIDKey(), s.recordKey(id), s.workKey(source.Node, id), operation.key} {
		row, found, err := kv.Get(ctx, name)
		if err != nil || !found || row.Revision != created.Revision {
			t.Fatalf("spawn row %q revision=%d found=%t err=%v expected revision %d", name, row.Revision, found, err, created.Revision)
		}
	}

	// Move its location to another node without changing the original request.
	plan := mesh.TopologyPlan{ID: "move-boundary", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node)}
	if _, err := s.ApplyTopology(ctx, plan); err != nil {
		t.Fatal(err)
	}
	otherRequest := SpawnKey{Scope: key.Scope, ID: "new-join"}
	if _, _, err := s.CreateKeyed(ctx, source, otherRequest, spec); !errors.Is(err, ErrFenced) {
		t.Fatalf("new create at old placement returned %v", err)
	}
	staleActor := mesh.Identity{Node: source.Node, Incarnation: "retired"}
	retry, replayed, err := s.CreateKeyed(ctx, staleActor, key, spec)
	if err != nil || !replayed || retry.Authority.Entity != id || retry.Authority.Node != target.Node ||
		retry.Authority.Epoch <= created.Authority.Epoch || retry.Fencing == created.Fencing {
		t.Fatalf("replay after placement changed: %+v replay=%t err=%v", retry.Authority, replayed, err)
	}
	// The lookup is an immutable creation result, even after despawn.
	deleted, err := s.Commit(ctx, target, retry, Update{State: retry.State, Deleted: true})
	if err != nil || !deleted.Deleted {
		t.Fatalf("delete player: deleted=%t err=%v", deleted.Deleted, err)
	}
	lookupID, found, err := s.LookupSpawn(ctx, key, spec)
	if err != nil || !found || lookupID != id {
		t.Fatalf("lookup after deletion: entity=%d found=%t err=%v", lookupID, found, err)
	}
	if record, replayed, err := s.CreateKeyed(ctx, target, key, spec); err != nil || !replayed ||
		record.Authority.Entity != id || !record.Deleted {
		t.Fatalf("replay after deletion: entity=%d deleted=%t replay=%t err=%v", record.Authority.Entity, record.Deleted, replayed, err)
	}
	seq, _, err := s.readEntitySequence(ctx)
	records, readErr := s.List(ctx)
	if err != nil || readErr != nil || seq != uint64(id) || len(records) != 1 {
		t.Fatalf("replay allocated a new ID: sequence=%d records=%d errors=%v %v", seq, len(records), err, readErr)
	}
}

func TestCreateKeyedCanonicalizesCompleteSpecWithinScope(t *testing.T) {
	ctx := context.Background()
	s, source, _ := setup(t, authoritykv.NewMemory())
	key := SpawnKey{Scope: "player-gateway", ID: "join-1"}
	spec := entity.Spec{Kind: "player", Position: foundation.Vec2{X: math.Copysign(0, -1)},
		Components: map[string]entity.Component{
			"name": {Public: true, Data: []byte("pilot")}, "profile": {Data: []byte{}},
		},
	}
	first, replayed, err := s.CreateKeyed(ctx, source, key, spec)
	if err != nil || replayed {
		t.Fatalf("first spawn: replay=%t err=%v", replayed, err)
	}
	identical := entity.Spec{Kind: spec.Kind, Components: map[string]entity.Component{
		"profile": {}, "name": {Public: true, Data: []byte("pilot")},
	}}
	if found, foundOK, err := s.LookupSpawn(ctx, key, identical); err != nil ||
		!foundOK || found != first.Authority.Entity {
		t.Fatalf("equivalent spec returned %d, %t, %v", found, foundOK, err)
	}
	for _, change := range []struct {
		name string
		edit func(*entity.Spec)
	}{
		{"kind", func(spec *entity.Spec) { spec.Kind = "npc" }},
		{"position", func(spec *entity.Spec) { spec.Position.Y++ }},
		{"velocity", func(spec *entity.Spec) { spec.Velocity.X++ }},
		{"component data", func(spec *entity.Spec) {
			spec.Components["name"] = entity.Component{Public: true, Data: []byte("other")}
		}},
		{"component privacy", func(spec *entity.Spec) {
			spec.Components["name"] = entity.Component{Data: []byte("pilot")}
		}},
		{"component name", func(spec *entity.Spec) {
			spec.Components["owner"] = spec.Components["name"]
			delete(spec.Components, "name")
		}},
	} {
		t.Run(change.name, func(t *testing.T) {
			different := identical
			different.Components = maps.Clone(different.Components)
			change.edit(&different)
			record, replayed, err := s.CreateKeyed(ctx, source, key, different)
			if !errors.Is(err, ErrOperationConflict) || replayed || record.Authority.Entity != 0 {
				t.Fatalf("different spawn returned entity=%d replay=%t err=%v", record.Authority.Entity, replayed, err)
			}
		})
	}

	invalid := entity.Spec{Kind: "player", Components: map[string]entity.Component{"\xff": {}}}
	if _, _, err := s.CreateKeyed(ctx, source, key, invalid); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("lossy JSON input returned %v", err)
	}
	otherScope := key
	otherScope.Scope = "another-application"
	other, replayed, err := s.CreateKeyed(ctx, source, otherScope, identical)
	if err != nil || replayed || other.Authority.Entity != first.Authority.Entity+1 {
		t.Fatalf("new scope returned entity=%d replay=%t err=%v", other.Authority.Entity, replayed, err)
	}
}

func TestCreateKeyedRecoversCommittedResultAfterLostAcknowledgement(t *testing.T) {
	for _, cancelAfterCommit := range []bool{false, true} {
		name := "original request still running"
		if cancelAfterCommit {
			name = "original connection closed"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			kv := &testKV{Store: authoritykv.NewMemory()}
			s, source, _ := setup(t, kv)
			key := SpawnKey{Scope: "player-gateway", ID: "join-1"}
			spec := entity.Spec{Kind: "player"}
			kv.arm(nil, func(ok bool, err error) (bool, error) {
				if !ok || err != nil {
					t.Fatalf("creation did not commit before dropping ACK: %t, %v", ok, err)
				}
				if cancelAfterCommit {
					cancel()
				}
				return false, authoritykv.ErrResultUnknown
			})
			record, replayed, err := s.CreateKeyed(ctx, source, key, spec)
			if cancelAfterCommit {
				if !errors.Is(err, authoritykv.ErrResultUnknown) || replayed || record.Authority.Entity != 0 {
					t.Fatalf("canceled first attempt: entity=%d replay=%t err=%v", record.Authority.Entity, replayed, err)
				}
			} else if err != nil || !replayed || record.Authority.Entity == 0 {
				t.Fatalf("resolved first ACK loss: entity=%d replay=%t err=%v", record.Authority.Entity, replayed, err)
			}
			restarted, err := New(kv, "test/world")
			if err != nil {
				t.Fatal(err)
			}
			r, replayed, err := restarted.CreateKeyed(context.Background(), mesh.Identity{}, key, spec)
			if err != nil || !replayed || r.Authority.Entity == 0 ||
				(record.Authority.Entity != 0 && record.Authority.Entity != r.Authority.Entity) {
				t.Fatalf("replay after process restart: entity=%d replay=%t err=%v", r.Authority.Entity, replayed, err)
			}
			seq, _, err := restarted.readEntitySequence(context.Background())
			if err != nil || uint64(r.Authority.Entity) != seq {
				t.Fatalf("sequence after retry = %d err=%v", seq, err)
			}
		})
	}
}

func TestConcurrentCreateKeyedAcrossNodesAllocatesOnce(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, target := setup(t, kv)
	key := SpawnKey{Scope: "player-gateway", ID: "join-1"}
	spec := entity.Spec{Kind: "player"}
	firstStarted, release := make(chan struct{}), make(chan struct{})
	kv.arm(func() {
		close(firstStarted)
		<-release
	}, nil)
	type outcome struct {
		entity foundation.EntityID
		replay bool
		err    error
	}
	firstDone := make(chan outcome, 1)
	go func() {
		r, replay, err := s.CreateKeyed(ctx, source, key, spec)
		firstDone <- outcome{r.Authority.Entity, replay, err}
	}()
	select {
	case <-firstStarted:
	case early := <-firstDone:
		t.Fatalf("first attempt returned before submitting CAS: %+v", early)
	}
	second, replayed, err := s.CreateKeyed(ctx, target, key, spec)
	close(release)
	first := <-firstDone
	if err != nil || replayed || first.err != nil || !first.replay || first.entity == 0 ||
		first.entity != second.Authority.Entity {
		t.Fatalf("competing spawns: first=%+v second=%d replay=%t err=%v", first, second.Authority.Entity, replayed, err)
	}
	seq, _, err := s.readEntitySequence(ctx)
	records, readErr := s.List(ctx)
	if err != nil || readErr != nil || seq != uint64(first.entity) || len(records) != 1 {
		t.Fatalf("competing spawn allocated more than once: sequence=%d records=%d errors=%v %v", seq, len(records), err, readErr)
	}
}
