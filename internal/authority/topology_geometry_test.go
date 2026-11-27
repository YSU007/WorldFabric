package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type failoverGeometryKV struct {
	*handoffKV
	leasedReplacement string
}

func (k *failoverGeometryKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	value, found, err := k.handoffKV.Get(ctx, key)
	if found && key == k.leasedReplacement {
		value.LeaseID = 1
	}
	return value, found, err
}

func (k *failoverGeometryKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	values, err := k.handoffKV.GetMany(ctx, keys)
	for i := range values {
		if values[i].Key == k.leasedReplacement {
			values[i].LeaseID = 1
		}
	}
	return values, err
}

func loseGeometryTestMember(t *testing.T, s *Store, kv *failoverGeometryKV, actor mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	if err := s.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{
		Key: s.leasedMemberKey(actor.Node), Data: []byte(actor.Incarnation),
	}})
	if !ok || err != nil {
		t.Fatalf("record prior leased membership: %t %v", ok, err)
	}
}

func TestSameCellFailoverPreservesUnrelatedReadyMigrations(t *testing.T) {
	ctx := context.Background()
	kv := &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	s, west, east := setup(t, kv)
	north := testMember("three", "north", "boot-north")
	spare := testMember("spare", "west", "boot-spare")
	for _, m := range []mesh.Member{north, spare} {
		if err := s.Attach(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	kv.leasedReplacement = s.memberKey(spare.Node)
	assignments := topologyAssignments(10, west.Node)
	assignments[1].Bounds.Max.X = 15
	assignments = append(assignments, mesh.Assignment{Cell: north.Cell, Node: north.Node, Bounds: foundation.Bounds{
		Min: foundation.Vec2{X: 15, Y: topologyBounds.Min.Y}, Max: topologyBounds.Max,
	}})
	if _, err := s.EnsureTopology(ctx, topologyBounds, assignments); err != nil {
		t.Fatal(err)
	}
	lost := createAt(t, s, west, 2)
	other := memberIdentity(north)
	refs := make([]HandoffRef, 2)
	for i := range refs {
		row := createAt(t, s, east, 12)
		move := Migration{
			ID: "unrelated", Target: other, TargetCell: north.Cell, GeometryVersion: 1,
			Destination: moving(row.State, 18),
		}
		if _, err := s.Begin(ctx, east, row, move); err != nil {
			t.Fatal(err)
		}
		refs[i] = HandoffRef{Entity: row.Authority.Entity, ID: move.ID}
		advance(t, s, east, row.Authority.Entity, move.ID, Frozen)
		advance(t, s, east, row.Authority.Entity, move.ID, Transferring)
		advance(t, s, other, row.Authority.Entity, move.ID, TargetReady)
	}

	changedAssignments := slices.Clone(assignments)
	changedAssignments[0].Node = spare.Node
	loseGeometryTestMember(t, s, kv, west)
	plan := mesh.TopologyPlan{ID: "owner-only", ExpectedVersion: 1, Assignments: changedAssignments}
	top, err := s.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare))
	if err != nil || top.Version != 2 || top.EffectiveGeometryVersion() != 1 {
		t.Fatalf("owner-only publication: %+v %v", top, err)
	}
	prior, err := s.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare))
	if err != nil || prior.Version != top.Version || prior.EffectiveGeometryVersion() != top.EffectiveGeometryVersion() {
		t.Fatalf("replayed owner-only publication: %+v %v", prior, err)
	}
	if moved := storedRecord(t, s, lost.Authority.Entity); identity(moved.Authority) != memberIdentity(spare) ||
		moved.Authority.Epoch != lost.Authority.Epoch+1 || moved.Fencing == lost.Fencing {
		t.Fatalf("failed owner was not fenced: %+v", moved)
	}

	rows, err := s.AdvanceBatch(ctx, east, east, other, refs, Committed)
	if err != nil || len(rows) != len(refs) {
		t.Fatalf("unrelated Ready cohort did not survive owner-only publication: %+v %v", rows, err)
	}
	for _, row := range rows {
		if identity(row.Authority) != other || row.State.Position.X != 18 || row.Migration.Stage != Committed {
			t.Fatalf("incorrect authority after the Ready CAS: %+v", row)
		}
	}
	if _, err := s.ConfirmHandoffBatch(ctx, other, east, refs); err != nil {
		t.Fatalf("published geometry cannot confirm its own migrations: %v", err)
	}

	changedAssignments[0].Bounds.Max.X = 9
	changedAssignments[1].Bounds.Min.X = 9
	top, err = s.ApplyTopology(ctx, mesh.TopologyPlan{ID: "boundary", ExpectedVersion: 2, Assignments: changedAssignments})
	if err != nil || top.Version != 3 || top.EffectiveGeometryVersion() != 3 {
		t.Fatalf("explicit geometry publication: %+v %v", top, err)
	}
	if _, err := s.ConfirmHandoffBatch(ctx, other, east, refs); !errors.Is(err, ErrConflict) {
		t.Fatalf("confirmation accepted the old geometry after an explicit change: %v", err)
	}
}

func TestReplacedDestinationCanAbortWithoutAdvancingAuthority(t *testing.T) {
	ctx := context.Background()
	kv := &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	s, west, east := setupTopology(t, kv)
	start := addTimer(t, s, east, createAt(t, s, east, 12))
	key := commandKey("cross-cell", "authority operation")
	move := Migration{
		ID: "ready-to-west", Target: west, TargetCell: "west", GeometryVersion: 1,
		Destination: moving(start.State, 8), Key: &key, Effect: &entity.Command{Kind: entity.Move,
			Target: start.Authority.Entity, Vector: foundation.Vec2{X: 8}},
	}
	id := start.Authority.Entity
	if _, err := s.Begin(ctx, east, start, move); err != nil {
		t.Fatal(err)
	}
	advance(t, s, east, id, move.ID, Frozen)
	advance(t, s, east, id, move.ID, Transferring)
	ready := advance(t, s, west, id, move.ID, TargetReady)
	if _, err := s.Advance(ctx, east, id, move.ID, Aborted); !errors.Is(err, ErrConflict) {
		t.Fatalf("aborted while the Ready target incarnation was live: %v", err)
	}

	spare := testMember("spare", "west", "boot-spare")
	if err := s.Attach(ctx, spare); err != nil {
		t.Fatal(err)
	}
	kv.leasedReplacement = s.memberKey(spare.Node)
	loseGeometryTestMember(t, s, kv, west)
	plan := mesh.TopologyPlan{ID: "replace-ready-target", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	if _, err := s.ApplyFailover(ctx, plan, west.Node, memberIdentity(spare)); err != nil {
		t.Fatal(err)
	}
	if err := s.Attach(ctx, testMember(west.Node, "west", "new-idle-incarnation")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Advance(ctx, east, id, move.ID, Committing); !errors.Is(err, ErrNoMember) || !errors.Is(err, ErrFenced) {
		t.Fatalf("stale target did not trigger source recovery: %v", err)
	}
	if unchanged := storedRecord(t, s, id); unchanged.Revision != ready.Revision || unchanged.Migration.Stage != TargetReady {
		t.Fatalf("failed advance rewrote the Ready row: %+v", unchanged)
	}
	aborted := advance(t, s, east, id, move.ID, Aborted)
	if aborted.Authority != start.Authority || aborted.Fencing != start.Fencing ||
		aborted.State.Position != start.State.Position || aborted.State.Version != start.State.Version ||
		!sameTimers(aborted.Timers, start.Timers) {
		t.Fatalf("abort changed source state, timers, or authority: %+v", aborted)
	}
	if settled, err := s.LookupReceipt(ctx, id, key); err != nil || settled {
		t.Fatalf("abort settled a command: %t %v", settled, err)
	}
	if err := s.CheckMember(ctx, memberIdentity(spare)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, east, aborted, Update{State: moving(aborted.State, 13), Timers: aborted.Timers}); err != nil {
		t.Fatalf("current source cannot resume after fenced abort: %v", err)
	}
}
