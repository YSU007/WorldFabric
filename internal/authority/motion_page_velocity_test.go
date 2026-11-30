package authority

import (
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type compactVelocityBackend interface {
	authoritykv.RevisionStore
	authoritykv.ScopedStore
}

type compactVelocityWitness struct {
	compactVelocityBackend
	readKeys  [][]string
	pointKeys []string
	attempts  int
	checks    []authoritykv.Check
	writes    []authoritykv.Write
	beforeCAS func()
	afterCAS  func(bool, int64, error) (bool, int64, error)
}

func (k *compactVelocityWitness) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	k.pointKeys = append(k.pointKeys, key)
	return k.compactVelocityBackend.Get(ctx, key)
}

func (k *compactVelocityWitness) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	k.readKeys = append(k.readKeys, slices.Clone(keys))
	return k.compactVelocityBackend.GetMany(ctx, keys)
}

func (k *compactVelocityWitness) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	k.attempts++
	k.checks, k.writes = slices.Clone(checks), slices.Clone(writes)
	before, after := k.beforeCAS, k.afterCAS
	k.beforeCAS, k.afterCAS = nil, nil
	if before != nil {
		before()
	}
	ok, revision, err := k.compactVelocityBackend.TransactRevision(ctx, checks, writes)
	if after != nil {
		return after(ok, revision, err)
	}
	return ok, revision, err
}

func TestCompactVelocityReusesExactPhysicalProof(t *testing.T) {
	testCompactVelocityReusesExactPhysicalProof(t, authoritykv.NewMemory())
}

func TestNativeCompactVelocityReusesExactPhysicalProof(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testCompactVelocityReusesExactPhysicalProof(t, kv)
}

func testCompactVelocityReusesExactPhysicalProof(t *testing.T, kv compactVelocityBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	unique, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	namespace, shape := "compact-velocity-"+unique, stickyBoundaryShape()
	witness := &compactVelocityWitness{compactVelocityBackend: kv}
	store, err := OpenStickyMotionPageTopology(ctx, witness, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	control, err := OpenStickyMotionPageTopology(ctx, kv, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "velocity-one"), testMember("two", "east", "velocity-two")
	for _, member := range []mesh.Member{west, east} {
		if err := control.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	owner, target := memberIdentity(west), memberIdentity(east)
	start, err := control.Create(ctx, owner, entity.Spec{Kind: "velocity", Position: foundation.Vec2{X: 2},
		Velocity: foundation.Vec2{X: 1}, Components: map[string]entity.Component{"value": {Public: true, Data: []byte("1")}}})
	if err != nil {
		t.Fatal(err)
	}
	id := start.Authority.Entity
	now := time.Now().UTC()
	timer := Timer{ID: "retain", At: now.Add(time.Hour), Command: entity.Command{Target: id, Kind: entity.SetVelocity}}
	start, err = control.Commit(ctx, owner, start, Update{State: start.State, Timers: []Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	actorPage := func(node foundation.NodeID) string { return store.motionPages.pageKey(node, id) }
	base := store.motionPages.physicalRecordKey(store.recordKey(id))
	publishPage := func(actor mesh.Identity) Record {
		t.Helper()
		writer, rows := motionRows(t, control, actor)
		written, err := writer.Commit(ctx, rows, now, time.Second)
		if err != nil || len(written) != 1 {
			t.Fatalf("prepare native page state: records=%d err=%v", len(written), err)
		}
		return written[0]
	}
	reads := func(key CommandKey, actor mesh.Identity, expected ...foundation.NodeID) {
		t.Helper()
		if len(witness.readKeys) != len(expected) || len(witness.pointKeys) != 0 {
			t.Fatalf("raw GetMany requests=%d, want %d: %v; point reads=%v", len(witness.readKeys), len(expected),
				witness.readKeys, witness.pointKeys)
		}
		for i, node := range expected {
			want := []string{base, store.receiptKey(id, key.ID), store.topologyKey(), store.memberKey(actor.Node), actorPage(node)}
			if !slices.Equal(witness.readKeys[i], want) {
				t.Fatalf("physical read did not contain one complete exact observation: %v, want %v", witness.readKeys[i], want)
			}
		}
		witness.readKeys = nil
	}

	positioned := publishPage(owner)
	topology, err := control.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	baseValue, present, err := kv.Get(ctx, base)
	if err != nil || !present {
		t.Fatalf("missing native physical base: %v", err)
	}
	memberValue, present, err := kv.Get(ctx, store.memberKey(owner.Node))
	if err != nil || !present {
		t.Fatalf("missing native member proof: %v", err)
	}
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	originalKey := commandKey("compact-velocity-original", "original")
	witness.readKeys, witness.pointKeys, witness.attempts = nil, nil, 0
	current, replayed, err := store.CommitVelocity(ctx, owner, positioned, originalKey, command)
	if err != nil || replayed || current.State.Position != positioned.State.Position ||
		current.State.Velocity != command.Vector || current.State.Version != positioned.State.Version+1 ||
		current.State.ViewVersion != positioned.State.ViewVersion || !reflect.DeepEqual(current.Timers, positioned.Timers) {
		t.Fatalf("velocity did not materialize the overlay with the standard receipt: %+v replay=%t err=%v", current, replayed, err)
	}
	reads(originalKey, owner, owner.Node)
	wantChecks := []authoritykv.Check{{Key: base, Revision: baseValue.Revision}, {Key: actorPage(owner.Node), Revision: positioned.Revision},
		{Key: store.memberKey(owner.Node), Revision: memberValue.Revision}, {Key: store.topologyKey(), Revision: topology.Revision},
		{Key: store.receiptKey(id, originalKey.ID)}, store.placementWriteFence}
	if witness.attempts != 1 || len(witness.checks) != len(wantChecks) || len(witness.writes) != 2 ||
		witness.writes[0].Key != store.receiptKey(id, originalKey.ID) || witness.writes[1].Key != base {
		t.Fatalf("expected one materialization transaction: %+v %+v", witness.checks, witness.writes)
	}
	for _, check := range wantChecks {
		if !slices.Contains(witness.checks, check) {
			t.Fatalf("materialization lacked fence %+v: %+v", check, witness.checks)
		}
	}

	condition := entity.PublicUintCondition{Kind: start.State.Kind, Key: "value", NonZero: true}
	if got, replayed, err := store.CommitGuardedLocalVelocity(ctx, owner, west.Cell, originalKey, command, condition); err != nil || !replayed || !reflect.DeepEqual(got, current) {
		t.Fatalf("same digest did not retain original receipt under valid guard: replay=%t err=%v", replayed, err)
	}
	reads(originalKey, owner, owner.Node)
	condition.Key = "missing"
	digestCollision := commandKey(originalKey.ID, "different command")
	if _, replayed, err := store.CommitGuardedLocalVelocity(ctx, owner, west.Cell, digestCollision, command, condition); replayed || !errors.Is(err, entity.ErrInvalidPublicUint) {
		t.Fatalf("guard stopped running before existing digest conflict: replay=%t err=%v", replayed, err)
	}
	reads(digestCollision, owner, owner.Node)

	beforeRace := publishPage(owner)
	casKey := commandKey("compact-velocity-loses", "must never apply")
	casCommand := command
	casCommand.Vector.X++
	casCommand.ExpectedViewVersion = beforeRace.State.ViewVersion
	var winner Record
	witness.beforeCAS = func() { winner = publishPage(owner) }
	witness.afterCAS = func(ok bool, revision int64, err error) (bool, int64, error) {
		if ok || revision != 0 || err != nil {
			t.Fatalf("etcd did not reject the first stale physical CAS: ok=%t revision=%d err=%v", ok, revision, err)
		}
		return ok, revision, err
	}
	if _, replayed, err := store.CommitLocalVelocity(ctx, owner, west.Cell, casKey, casCommand); replayed || !errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("retry did not evaluate the exact newer position/version: replay=%t err=%v", replayed, err)
	}
	if !slices.Equal(witness.pointKeys, []string{store.placementModeKey()}) {
		t.Fatalf("failed compare did not preserve the namespace-mode classification: %v", witness.pointKeys)
	}
	witness.pointKeys = nil
	reads(casKey, owner, owner.Node, owner.Node)
	if witness.attempts != 2 || winner.State.ViewVersion != beforeRace.State.ViewVersion+1 {
		t.Fatalf("expected one rejected native CAS then a new read: attempts=%d winner=%+v", witness.attempts, winner)
	}
	if found, err := control.LookupReceipt(ctx, id, casKey); err != nil || found {
		t.Fatalf("losing native CAS consumed receipt: found=%t err=%v", found, err)
	}

	unknownKey := commandKey("compact-velocity-unknown", "retry same key only")
	witness.afterCAS = func(ok bool, revision int64, err error) (bool, int64, error) {
		if !ok || revision <= winner.Revision || err != nil {
			t.Fatalf("missing successful native CAS before simulated loss: ok=%t revision=%d err=%v", ok, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	casCommand.ExpectedViewVersion = 0
	if _, replayed, err := store.CommitLocalVelocity(ctx, owner, west.Cell, unknownKey, casCommand); replayed || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost acknowledgement was retried internally: replay=%t err=%v", replayed, err)
	}
	reads(unknownKey, owner, owner.Node)
	received, replayed, err := store.CommitLocalVelocity(ctx, owner, west.Cell, unknownKey, casCommand)
	if err != nil || !replayed || received.State.Version != winner.State.Version+1 ||
		received.State.Position != winner.State.Position || witness.attempts != 3 {
		t.Fatalf("same-key retry did not replay the one authoritative effect: %+v replay=%t err=%v", received, replayed, err)
	}
	reads(unknownKey, owner, owner.Node)

	intent := Migration{ID: OffloadMigrationID("compact-velocity-route"), Target: target, TargetCell: east.Cell,
		GeometryVersion: topology.Topology.EffectiveGeometryVersion(), Destination: received.State}
	if _, err := control.Begin(ctx, owner, received, intent); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed} {
		caller := owner
		if stage == TargetReady {
			caller = target
		}
		advance(t, control, caller, id, intent.ID, stage)
	}
	foreign := publishPage(target)
	redirectKey := commandKey("compact-velocity-stale-route", "unrouted")
	if _, replayed, err := store.CommitLocalVelocity(ctx, owner, west.Cell, redirectKey, command); replayed || !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("foreign page became a local velocity route: replay=%t err=%v", replayed, err)
	}
	reads(redirectKey, owner, owner.Node, target.Node)
	got, replayed, err := store.CommitVelocity(ctx, owner, received, originalKey, command)
	if err != nil || !replayed || !reflect.DeepEqual(got, foreign) || got.Authority.Node != target.Node ||
		got.Authority.Epoch != received.Authority.Epoch+1 || witness.attempts != 3 {
		t.Fatalf("remote replay did not use new authority page and original receipt: %+v replay=%t err=%v", got, replayed, err)
	}
	reads(originalKey, owner, owner.Node, target.Node)
	t.Logf("compact velocity one native exact read + CAS; losing page CAS retained no receipt; foreign replay read both selectors; final Epoch %d",
		got.Authority.Epoch)
}

func TestCompactMotionAckVelocityFencesAndReplays(t *testing.T) {
	testCompactMotionAckVelocity(t, authoritykv.NewMemory())
}

func TestNativeCompactMotionAckVelocityFencesAndReplays(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testCompactMotionAckVelocity(t, kv)
}

func testCompactMotionAckVelocity(t *testing.T, kv compactVelocityBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	unique, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	witness := &compactVelocityWitness{compactVelocityBackend: kv}
	store, err := OpenStickyMotionPageTopology(ctx, witness, "compact-motion-ack-"+unique, stickyBoundaryShape())
	if err != nil {
		t.Fatal(err)
	}
	attach := func(member mesh.Member) {
		t.Helper()
		if etcd, ok := kv.(*authoritykv.Etcd); ok {
			lease, err := etcd.GrantLease(ctx, 60)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.AttachLeased(ctx, member, lease.ID); err != nil {
				t.Fatal(err)
			}
			return
		}
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	member := testMember("one", "west", "compact-ack-one")
	attach(member)
	actor := memberIdentity(member)
	start, err := store.Create(ctx, actor, entity.Spec{Kind: "subject", Position: foundation.Vec2{X: 2},
		Velocity: foundation.Vec2{X: 1}, Components: map[string]entity.Component{
			"health": {Public: true, Data: []byte("10")}, "private": {Data: []byte("only the authority")},
		}})
	if err != nil {
		t.Fatal(err)
	}
	id := start.Authority.Entity
	base := store.motionPages.physicalRecordKey(store.recordKey(id))
	page := store.motionPages.pageKey(actor.Node, id)
	testWatch := func(old Record, key CommandKey) {
		t.Helper()
		baseValue, found, err := kv.Get(ctx, base)
		if err != nil || !found {
			t.Fatalf("load preceding physical base: %t, %v", found, err)
		}
		topology, err := store.TopologyState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		memberRow, found, err := kv.Get(ctx, store.memberKey(actor.Node))
		if err != nil || !found {
			t.Fatalf("load preceding member: %t, %v", found, err)
		}
		witness.readKeys, witness.pointKeys, witness.attempts = nil, nil, 0
		witness.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
			t.Helper()
			want := []authoritykv.Check{{Key: base, Revision: baseValue.Revision}, {Key: page, Revision: old.Revision},
				{Key: store.memberKey(actor.Node), Revision: memberRow.Revision}, {Key: store.topologyKey(), Revision: topology.Revision},
				{Key: store.receiptKey(id, key.ID)}, store.placementWriteFence}
			for _, check := range want {
				if !slices.Contains(witness.checks, check) {
					t.Fatalf("compact acknowledgement missed comparison %+v", check)
				}
			}
			if !applied || revision <= old.Revision || err != nil || len(witness.checks) != len(want) ||
				len(witness.writes) != 2 || witness.writes[0].Key != store.receiptKey(id, key.ID) || witness.writes[1].Key != base {
				t.Fatalf("incorrect compact commit: applied=%t revision=%d err=%v checks=%v writes=%d",
					applied, revision, err, witness.checks, len(witness.writes))
			}
			return false, 0, authoritykv.ErrResultUnknown
		}
	}

	condition := entity.PublicUintCondition{Kind: start.State.Kind, Key: "health", NonZero: true}
	input := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}
	old, proof := proveMotionVelocity(t, store, actor, id)
	key := commandKey("compact-proof", "change speed")
	testWatch(old, key)
	if _, err := store.CommitGuardedVelocityFromMotionProof(ctx, actor, member.Cell, key, input, condition, proof); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous command was retried: %v", err)
	}
	if len(witness.readKeys) != 0 || len(witness.pointKeys) != 0 || witness.attempts != 1 {
		t.Fatalf("acknowledged proof ran additional storage calls: batch=%v point=%v transactions=%d",
			witness.readKeys, witness.pointKeys, witness.attempts)
	}
	current, replayed, err := store.CommitGuardedLocalVelocity(ctx, actor, member.Cell, key, input, condition)
	if err != nil || !replayed || current.State.Position != old.State.Position || current.State.Velocity != input.Vector ||
		string(current.State.Components["private"].Data) != "only the authority" || current.State.Version != old.State.Version+1 {
		t.Fatalf("lost response did not replay canonical update: %+v replay=%t err=%v", current, replayed, err)
	}

	for _, modified := range []string{base, page} {
		_, proof := proveMotionVelocity(t, store, actor, id)
		row, found, err := kv.Get(ctx, modified)
		if err != nil || !found {
			t.Fatalf("load physical row to change: %t, %v", found, err)
		}
		if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: modified, Data: row.Data}}); !ok || err != nil {
			t.Fatalf("change physical revision: %t, %v", ok, err)
		}
		key := commandKey("stale-proof", "do not apply")
		if _, err := store.CommitGuardedVelocityFromMotionProof(ctx, actor, member.Cell, key, input, condition, proof); !errors.Is(err, ErrMotionVelocityCompare) {
			t.Fatalf("did not reject stale %s proof: %v", modified, err)
		}
		if found, err := store.LookupReceipt(ctx, id, key); found || err != nil {
			t.Fatalf("rejected compact proof wrote a receipt: %t, %v", found, err)
		}
	}

	writer, rows := motionRows(t, store, actor)
	witness.afterCAS = func(ok bool, revision int64, err error) (bool, int64, error) {
		if !ok || revision <= 0 || err != nil {
			t.Fatalf("compact motion was not committed before lost acknowledgement: %t %d %v", ok, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	_, readback, err := writer.CommitWithVelocityProofs(ctx, rows, time.Now(), time.Second,
		func(foundation.EntityID, MotionVelocityProof) { t.Fatal("unverified compact write produced a proof") })
	if readback || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("ambiguous compact motion response changed: %t %v", readback, err)
	}

	_, beforeReplacement := proveMotionVelocity(t, store, actor, id)
	if err := store.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	retired := commandKey("retired-member", "must not settle")
	if _, err := store.CommitGuardedVelocityFromMotionProof(ctx, actor, member.Cell, retired, input, condition, beforeReplacement); !errors.Is(err, ErrMotionVelocityCompare) {
		t.Fatalf("removed member admitted an acknowledged proof: %v", err)
	}
	member.Incarnation = "compact-ack-two"
	attach(member)
	if _, err := store.CommitGuardedVelocityFromMotionProof(ctx, actor, member.Cell, retired, input, condition, beforeReplacement); !errors.Is(err, ErrMotionVelocityCompare) {
		t.Fatalf("previous incarnation survived member replacement: %v", err)
	}
	if found, err := store.LookupReceipt(ctx, id, retired); found || err != nil {
		t.Fatalf("replaced member wrote a receipt: %t, %v", found, err)
	}
}
