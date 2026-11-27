package authority

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type geometryRetargetKV struct {
	*authoritykv.Memory
	progress     string
	before       func()
	loseRetarget bool
	losePage     bool
}

func (k *geometryRetargetKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	progress, records := false, false
	for _, write := range writes {
		progress = progress || (write.Key == k.progress && !write.Delete)
		records = records || strings.Contains(write.Key, "/records/")
	}
	if progress && k.before != nil {
		before := k.before
		k.before = nil
		before()
	}
	ok, err := k.Memory.Transact(ctx, checks, writes)
	if !ok || err != nil || !progress {
		return ok, err
	}
	if k.loseRetarget {
		k.loseRetarget = false
		return false, authoritykv.ErrResultUnknown
	}
	if records && k.losePage {
		k.losePage = false
		return false, authoritykv.ErrResultUnknown
	}
	return ok, err
}

func TestGeometryRetargetFencesReturningMember(t *testing.T) {
	ctx := context.Background()
	kv := &geometryRetargetKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	kv.progress = s.geometryKey()
	replacement := testMember("spare", "east", "next")
	wrongCell := testMember("wrong", "west", "wrong-1")
	for _, member := range []mesh.Member{replacement, wrongCell} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	createAt(t, s, west, 8)
	kv.losePage = true
	plan := mesh.TopologyPlan{ID: "returning-owner", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node), Staged: true}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("stage first page: %v", err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, replacement.Node, "zone-next"); !errors.Is(err, ErrConflict) {
		t.Fatalf("retarget a live member: %v", err)
	}
	if err := s.Detach(ctx, east); err != nil {
		t.Fatal(err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, "unattached", ""); !errors.Is(err, ErrNoMember) {
		t.Fatalf("retarget to an absent member: %v", err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, wrongCell.Node, ""); !errors.Is(err, ErrFenced) {
		t.Fatalf("retarget to a mismatched cell: %v", err)
	}
	if err := s.RetargetTopology(ctx, "different-plan", east.Node, replacement.Node, "zone-next"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retarget an unknown change: %v", err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, west.Node, ""); !errors.Is(err, ErrConflict) {
		t.Fatalf("retarget to another active cell: %v", err)
	}

	before, revision, err := s.readGeometry(ctx)
	if err != nil {
		t.Fatal(err)
	}
	kv.before = func() {
		returned := testMember(east.Node, "east", "returned-before-cas")
		if err := s.Attach(ctx, returned); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, replacement.Node, "zone-next"); !errors.Is(err, ErrConflict) {
		t.Fatalf("retarget won after the prior node returned: %v", err)
	}
	after, current, err := s.readGeometry(ctx)
	if err != nil || revision != current || !reflect.DeepEqual(before, after) {
		t.Fatalf("a rejected retarget wrote plan state: before=%+v after=%+v err=%v", before, after, err)
	}
	if err := s.CancelTopology(ctx, plan.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("failed retarget cleared the written fence: %v", err)
	}
	assertTopologyVersion(t, s, 1)
}

func TestGeometryRetargetResumesAllPreviousTargets(t *testing.T) {
	ctx := context.Background()
	kv := &geometryRetargetKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	kv.progress = s.geometryKey()
	openWorkIndex(t, s)
	first := testMember("spare-a", "east", "spare-a-1")
	second := testMember("spare-b", "east", "spare-b-1")
	for _, member := range []mesh.Member{first, second} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	entries := make([]Record, 2*standbyPageSize)
	for i := range entries {
		entries[i] = addTimer(t, s, west, createAt(t, s, west, 8))
	}
	stays := createAt(t, s, west, 1)
	existing := addTimer(t, s, east, createAt(t, s, east, 12))
	kv.losePage = true
	plan := mesh.TopologyPlan{ID: "change-target-twice", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node), Staged: true}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("stage first target: %v", err)
	}
	if err := s.Detach(ctx, east); err != nil {
		t.Fatal(err)
	}
	kv.loseRetarget = true
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, first.Node, "zone-a"); err != nil || kv.loseRetarget {
		t.Fatalf("retarget with lost acknowledgement: %v", err)
	}
	saved, revision, err := s.readGeometry(ctx)
	original := mesh.Topology{Assignments: plan.Assignments}
	canonicalTopology(&original)
	if err != nil || !saved.Written || saved.Processed != standbyPageSize ||
		saved.Phase != geometryPreflight || saved.Cursor != "" || saved.Scope != 0 ||
		len(saved.Retargets) != 1 || !slices.Equal(saved.Request.Assignments, original.Assignments) {
		t.Fatalf("retarget did not preserve plan intent, progress, or original inputs: %+v %v", saved, err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, first.Node, "zone-a"); err != nil {
		t.Fatal(err)
	}
	change, rev, err := s.readGeometry(ctx)
	if err != nil || rev != revision || !reflect.DeepEqual(change, saved) {
		t.Fatalf("duplicate retarget rewrote plan: %+v %v", change, err)
	}
	if _, err := s.GetActive(ctx, entries[0].Authority.Entity); !errors.Is(err, ErrFrozen) {
		t.Fatalf("retarget opened partially staged authority: %v", err)
	}
	kv.losePage = true
	if _, _, err := s.ResumeTopology(ctx); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("stage first replacement: %v", err)
	}
	oldRows := make([]Record, len(entries))
	seenOld, seenFirst := false, false
	for i, entry := range entries {
		oldRows[i] = storedRecord(t, s, entry.Authority.Entity)
		seenOld = seenOld || oldRows[i].Authority.Node == east.Node
		seenFirst = seenFirst || oldRows[i].Authority.Node == first.Node
	}
	if !seenOld || !seenFirst {
		t.Fatal("expected durable rows under both historical targets")
	}

	if err := s.Detach(ctx, memberIdentity(first)); err != nil {
		t.Fatal(err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, first.Node, second.Node, "zone-b"); err != nil {
		t.Fatal(err)
	}
	if err := s.CancelTopology(ctx, plan.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("retargeted plan became cancellable: %v", err)
	}
	assertTopologyVersion(t, s, 1)
	topology, published, err := s.ResumeTopology(ctx)
	if err != nil || !published || topology.ChangeID != plan.ID || topology.Version != 2 {
		t.Fatalf("resumption changed the plan identity or did not publish: %+v %v %v", topology, published, err)
	}
	if !slices.ContainsFunc(topology.Assignments, func(a mesh.Assignment) bool {
		return a.Cell == "east" && a.Node == second.Node && a.Zone == "zone-b"
	}) {
		t.Fatalf("published actual assignments omit the new target: %+v", topology.Assignments)
	}
	for i, entry := range entries {
		got := storedRecord(t, s, entry.Authority.Entity)
		if got.Authority != assign(entry.Authority.Entity, oldRows[i].Authority.Epoch+1, second) ||
			got.Fencing == oldRows[i].Fencing || got.Fencing == entry.Fencing ||
			!reflect.DeepEqual(got.State, entry.State) || !reflect.DeepEqual(got.Timers, entry.Timers) {
			t.Fatalf("entity %d was lost or moved more than once at the replacement: %+v", entry.Authority.Entity, got)
		}
	}
	got := storedRecord(t, s, existing.Authority.Entity)
	if got.Authority != assign(existing.Authority.Entity, existing.Authority.Epoch+1, second) ||
		!reflect.DeepEqual(got.State, existing.State) || !reflect.DeepEqual(got.Timers, existing.Timers) {
		t.Fatalf("retained target lost original ownership state: %+v", got)
	}
	if got := storedRecord(t, s, stays.Authority.Entity); !reflect.DeepEqual(got, stays) {
		t.Fatalf("left-side record changed without moving: %+v", got)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, first.Node, "zone-a"); err != nil {
		t.Fatalf("historical retarget was not recognized after publication: %v", err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, first.Node, "changed-zone"); !errors.Is(err, ErrConflict) {
		t.Fatalf("historical retarget accepted a changed zone: %v", err)
	}
	same := plan
	same.Assignments = slices.Clone(plan.Assignments)
	slices.Reverse(same.Assignments)
	result, err := s.ApplyTopology(ctx, same)
	if err != nil || !reflect.DeepEqual(result, topology) {
		t.Fatalf("original plan did not replay the actual assignments: %+v %v", result, err)
	}
	changed := plan
	changed.Assignments = topology.Assignments
	if _, err := s.ApplyTopology(ctx, changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("actual assignments overwritten the original request binding: %v", err)
	}
}

func TestGeometryRetargetRejectsNodeStillPublishedInRemovedCell(t *testing.T) {
	ctx := context.Background()
	kv := &geometryRetargetKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	kv.progress = s.geometryKey()
	createAt(t, s, west, 2)
	kv.losePage = true
	plan := mesh.TopologyPlan{ID: "merge-detached-source-role", ExpectedVersion: 1, Staged: true, Assignments: []mesh.Assignment{
		{Cell: "east", Node: east.Node, Bounds: topologyBounds},
	}}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("stage a merge before publication: %v", err)
	}
	for _, original := range []mesh.Identity{west, east} {
		if err := s.Detach(ctx, original); err != nil {
			t.Fatal(err)
		}
	}
	// Even a valid replacement membership for east cannot supersede the
	// currently published west Cell assignment of this NodeID.
	if err := s.Attach(ctx, testMember(west.Node, "east", "mismatched-published-role")); err != nil {
		t.Fatal(err)
	}
	if err := s.RetargetTopology(ctx, plan.ID, east.Node, west.Node, "test-zone"); !errors.Is(err, ErrConflict) {
		t.Fatalf("retarget reused a NodeID still published in a different cell: %v", err)
	}
	change, _, err := s.readGeometry(ctx)
	if err != nil || len(change.Retargets) != 0 || !change.Written {
		t.Fatalf("invalid role changed the frozen plan: %+v, %v", change, err)
	}
	assertTopologyVersion(t, s, 1)
}

func TestGeometryRetargetSurvivesStalePreflightFailure(t *testing.T) {
	ctx := context.Background()
	kv := &standbyLargeRecordKV{failoverGeometryKV: &failoverGeometryKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}}
	s, west, east := setupTopology(t, kv)
	spare := testMember("spare", "east", "retarget-after-probe")
	if err := s.Attach(ctx, spare); err != nil {
		t.Fatal(err)
	}
	original, err := s.Create(ctx, west, largeStandbySpec())
	if err != nil {
		t.Fatal(err)
	}
	change := mesh.TopologyPlan{ID: "superseded-preflight", ExpectedVersion: 1, Staged: true,
		Assignments: topologyAssignments(6, west.Node)}
	kv.recordKey, kv.reject = s.recordKey(original.Authority.Entity), true
	kv.beforeReject = func() {
		// The old target becomes unavailable during the unsuccessful size
		// probe. The modified plan no longer has the failing request.
		if err := s.Detach(ctx, east); err != nil {
			t.Fatal(err)
		}
		if err := s.RetargetTopology(ctx, change.ID, east.Node, spare.Node, "replacement-zone"); err != nil {
			t.Fatal(err)
		}
		kv.reject = false
	}
	top, err := s.ApplyTopology(ctx, change)
	if err != nil || top.Version != 2 || top.ChangeID != change.ID {
		t.Fatalf("an obsolete preflight canceled the repaired plan: %+v %v", top, err)
	}
	row, err := s.GetActive(ctx, original.Authority.Entity)
	if err != nil || identity(row.Authority) != memberIdentity(spare) || row.Authority.Epoch != original.Authority.Epoch+1 {
		t.Fatalf("incorrect authority after retargeting during preflight: %+v %v", row.Authority, err)
	}
}
