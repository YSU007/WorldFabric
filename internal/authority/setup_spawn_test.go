package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

type setupSpawnKV struct {
	*authoritykv.Memory
	before func(context.Context) error
	lost   bool
}

func (kv *setupSpawnKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if kv.before != nil {
		hook := kv.before
		kv.before = nil
		if err := hook(ctx); err != nil {
			return false, 0, err
		}
	}
	ok, rev, err := kv.Memory.TransactRevision(ctx, checks, writes)
	if ok && err == nil && kv.lost {
		kv.lost = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, rev, err
}

func TestSetupSpawnBatchPreservesOrderAndFencesOnGuardedStore(t *testing.T) {
	ctx := context.Background()
	west, east := testMember("one", "west", "setup-west"), testMember("two", "east", "setup-east")
	open := func(kv authoritykv.Store, name string) *Store {
		t.Helper()
		store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, kv, name, stickyBoundaryShape(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
			t.Fatal(err)
		}
		for _, member := range []mesh.Member{west, east} {
			if err := store.Attach(ctx, member); err != nil {
				t.Fatal(err)
			}
		}
		return store
	}
	backend := &setupSpawnKV{Memory: authoritykv.NewMemory()}
	store := open(backend, "setup-batch")
	journal := store.EnableLifecycleEvents()
	serial := open(authoritykv.NewMemory(), "setup-serial")
	req := mesh.SetupSpawnRequest{World: "world", Space: "space", Run: "test-run", ClusterID: 7}
	var expected []Record
	for i := range mesh.MaxSetupSpawnRows {
		member, x := west, 9.0
		if i%2 != 0 {
			member, x = east, 10
		}
		spec := entity.Spec{Kind: "npc", Position: foundation.Vec2{X: x, Y: float64(i % 5)},
			Components: map[string]entity.Component{"name": {Public: true, Data: []byte{byte(i)}}}}
		want, err := serial.Create(ctx, memberIdentity(member), spec)
		if err != nil {
			t.Fatal(err)
		}
		expected = append(expected, want)
		req.Specs = append(req.Specs, spec)
	}
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(west), req); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("unreserved setup began: %v", err)
	}
	prepare := mesh.SetupPrepareRequest{World: req.World, Space: req.Space, Run: req.Run, Total: len(req.Specs)}
	if err := store.PrepareSetupSpawn(ctx, memberIdentity(west), prepare); err != nil {
		t.Fatal(err)
	}
	tall := req
	tall.Specs = append(append([]entity.Spec(nil), req.Specs...), req.Specs[0])
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(west), tall); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("overlong batch passed admission: %v", err)
	}
	large := req
	large.Specs = append([]entity.Spec(nil), req.Specs...)
	for i := range large.Specs {
		large.Specs[i].Components = map[string]entity.Component{"payload": {Data: make([]byte, entity.MaxComponentBytes)}}
	}
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(west), large); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("oversize payload passed admission: %v", err)
	}
	other := prepare
	other.Run = "other-run"
	if err := store.PrepareSetupSpawn(ctx, memberIdentity(east), other); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("a second run reused the setup reservation: %v", err)
	}
	req.Specs[0].Position.X = -1
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(east), req); !errors.Is(err, ErrFenced) {
		t.Fatalf("out-of-world batch accepted: %v", err)
	}
	req.Specs[0] = expected[0].State.Spec

	// Changing the remote member after the initial read must prevent the
	// entire batch and its receipt from taking effect.
	backend.before = func(ctx context.Context) error {
		key := store.memberKey(east.Node)
		value, found, err := backend.Get(ctx, key)
		if err != nil || !found {
			return errors.New("cannot refresh missing test member")
		}
		_, _, err = backend.Memory.TransactRevision(ctx, []authoritykv.Check{{Key: key, Revision: value.Revision}},
			[]authoritykv.Write{{Key: key, Data: value.Data}})
		return err
	}
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(west), req); !errors.Is(err, ErrConflict) {
		t.Fatalf("batch crossed a member fence: %v", err)
	}
	if sequence, _, err := store.readEntitySequence(ctx); err != nil || sequence != 0 {
		t.Fatalf("rejected batch advanced the global sequence: %d %v", sequence, err)
	}
	backend.lost = true
	got, err := store.CreateSetupBatch(ctx, memberIdentity(west), req)
	if err != nil || got.Through != mesh.MaxSetupSpawnRows || got.Revision <= 0 || backend.lost {
		t.Fatalf("receipt did not resolve a lost commit result: %+v, %v", got, err)
	}
	again, err := store.CreateSetupBatch(ctx, memberIdentity(east), req)
	if err != nil || again != got {
		t.Fatalf("wrong replay on the other Worker: %+v, %v", again, err)
	}
	if sealed, err := store.SetupSealedRevision(ctx, req.Run); err != nil || sealed != got.Revision {
		t.Fatalf("final batch did not seal at its own revision: %d %v", sealed, err)
	}
	if err := store.PrepareSetupSpawn(ctx, memberIdentity(west), prepare); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("a sealed setup accepted a fresh preparation: %v", err)
	}
	for _, want := range expected {
		gotRow, err := store.Get(ctx, want.Authority.Entity)
		if err != nil || gotRow.Authority != want.Authority || !reflect.DeepEqual(gotRow.State, want.State) ||
			gotRow.Revision != got.Revision || gotRow.Fencing == "" {
			t.Fatalf("ordered row %d differs from serial setup: %+v, %v", want.Authority.Entity, gotRow, err)
		}
		marker, found, err := backend.Get(ctx, store.workKey(gotRow.Authority.Node, gotRow.Authority.Entity))
		if err != nil || !found || marker.Revision != got.Revision {
			t.Fatalf("atomic work marker missing for %d: %+v, %v", gotRow.Authority.Entity, marker, err)
		}
	}
	for _, member := range []mesh.Member{west, east} {
		stamp, found, err := backend.Get(ctx, store.workRosterStampKey(member.Node))
		if err != nil || !found || stamp.Revision != got.Revision {
			t.Fatalf("atomic work stamp missing for %s: %+v, %v", member.Node, stamp, err)
		}
	}
	unconfirmed := journal.Read(runtimeevents.Cursor{}, runtimeevents.MaxPage, runtimeevents.Filter{Type: runtimeevents.EntityCreated})
	if len(unconfirmed.Events) != 0 || unconfirmed.Next.Dropped != 1 {
		t.Fatalf("ambiguous setup produced definitive events or lost its gap: %+v", unconfirmed)
	}
	confirmed := open(authoritykv.NewMemory(), "setup-observed")
	observed := confirmed.EnableLifecycleEvents()
	if err := confirmed.PrepareSetupSpawn(ctx, memberIdentity(west), prepare); err != nil {
		t.Fatal(err)
	}
	accepted, err := confirmed.CreateSetupBatch(ctx, memberIdentity(west), req)
	if err != nil {
		t.Fatal(err)
	}
	if replayed, err := confirmed.CreateSetupBatch(ctx, memberIdentity(west), req); err != nil || replayed != accepted {
		t.Fatalf("event-enabled setup replay %+v %v", replayed, err)
	}
	seen := 0
	for cursor := (runtimeevents.Cursor{}); ; {
		page := observed.Read(cursor, runtimeevents.MaxPage, runtimeevents.Filter{Type: runtimeevents.EntityCreated})
		for _, event := range page.Events {
			if seen >= len(expected) || event.Entity != expected[seen].Authority.Entity ||
				event.Actor != west.Node || event.Owner != expected[seen].Authority.Node || event.Revision != accepted.Revision {
				t.Fatalf("unexpected setup event at entry %d: %+v", seen, event)
			}
			seen++
		}
		if !page.More {
			break
		}
		cursor = page.Next
	}
	if seen != len(expected) {
		t.Fatalf("observed %d created entities, expected %d", seen, len(expected))
	}
	req.Specs[0].Position.X--
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(east), req); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("changed replay reused committed IDs: %v", err)
	}
	req.After = got.Through + 1
	if _, err := store.CreateSetupBatch(ctx, memberIdentity(east), req); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("sequence gap reused IDs: %v", err)
	}
	if row, err := store.Create(ctx, memberIdentity(east), expected[1].State.Spec); err != nil ||
		row.Authority.Entity != got.Through+1 {
		t.Fatalf("rejected batch changed subsequent allocation: %+v, %v", row, err)
	}
}
