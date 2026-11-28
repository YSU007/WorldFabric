package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestDynamicNodeAdmissionReplaysAndRetires(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	store, _, _ := setupTopology(t, kv)
	want := mesh.NodeAddRequest{Node: "three", Cell: "middle", Zone: "zone-c"}
	dropAck := func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("admission change did not commit: %t %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	}
	kv.after = dropAck
	reserved, err := store.AddNode(ctx, want)
	if err != nil || reserved.NodeAddRequest != want || reserved.Retired {
		t.Fatalf("lost Add acknowledgment did not reconcile: %+v %v", reserved, err)
	}
	reopened, err := New(kv, "test/world")
	if err != nil {
		t.Fatal(err)
	}
	if again, err := reopened.AddNode(ctx, want); err != nil || again != reserved {
		t.Fatalf("reopened reservation: %+v %v", again, err)
	}
	conflict := want
	conflict.Zone = "another-zone"
	if _, err := reopened.AddNode(ctx, conflict); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed reservation intent: %v", err)
	}
	wrong := testMember(want.Node, "west", "wrong-cell")
	if err := reopened.Attach(ctx, wrong); !errors.Is(err, ErrFenced) {
		t.Fatalf("attached mismatched placement: %v", err)
	}
	member := testMember(want.Node, want.Cell, "first-boot")
	if err := reopened.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.RetireNode(ctx, want.Node); !errors.Is(err, ErrConflict) {
		t.Fatalf("retired a live member: %v", err)
	}
	if err := reopened.Detach(ctx, memberIdentity(member)); err != nil {
		t.Fatal(err)
	}
	kv.after = dropAck
	retired, err := reopened.RetireNode(ctx, want.Node)
	if err != nil || retired.NodeAddRequest != want || !retired.Retired {
		t.Fatalf("lost Retire acknowledgment did not reconcile: %+v %v", retired, err)
	}
	if again, err := store.RetireNode(ctx, want.Node); err != nil || again != retired {
		t.Fatalf("retire replay: %+v %v", again, err)
	}
	if _, err := store.AddNode(ctx, want); !errors.Is(err, ErrFenced) {
		t.Fatalf("retired NodeID reusable: %v", err)
	}
	member.Incarnation = "fresh-boot"
	if err := store.Attach(ctx, member); !errors.Is(err, ErrFenced) {
		t.Fatalf("retired NodeID accepted a fresh incarnation: %v", err)
	}
	// An old Attach implementation checked standby fence absence even
	// before it understood the new admission record.
	fence := store.standbyFenceKey(want.Node)
	value, found, err := kv.Get(ctx, fence)
	if err != nil || !found || value.LeaseID != 0 || string(value.Data) != retiredNodeFence {
		t.Fatalf("missing permanent legacy fence: %+v %v %v", value, found, err)
	}
	if ok, err := kv.Transact(ctx, []authoritykv.Check{{Key: fence}, {Key: store.memberKey(want.Node)}},
		[]authoritykv.Write{{Key: store.memberKey(want.Node), Data: []byte("old attach")}}); ok || err != nil {
		t.Fatalf("legacy presence guards passed after retirement: %v %v", ok, err)
	}
}

func TestDynamicNodeAdmissionRacesBlockUnsafeMutation(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"retire before attach", "attach before retire", "geometry begins before retire", "standby begins before retire"} {
		t.Run(mode, func(t *testing.T) {
			kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
			store, _, _ := setupTopology(t, kv)
			request := mesh.NodeAddRequest{Node: "three", Cell: "middle"}
			if _, err := store.AddNode(ctx, request); err != nil {
				t.Fatal(err)
			}
			member := testMember(request.Node, request.Cell, "racing")
			if mode == "retire before attach" {
				kv.before = func() {
					if _, err := store.RetireNode(ctx, request.Node); err != nil {
						t.Fatal(err)
					}
				}
				if err := store.Attach(ctx, member); !errors.Is(err, ErrFenced) {
					t.Fatalf("prepared Attach passed permanent fence: %v", err)
				}
				return
			}
			kv.before = func() {
				if mode == "attach before retire" {
					if err := store.Attach(ctx, member); err != nil {
						t.Fatal(err)
					}
					return
				}
				key := store.geometryKey()
				if mode == "standby begins before retire" {
					key = store.standbyRecoveryKey()
				}
				// Only the presence of the durable reservation is relevant
				// here. No Advance or recovery call reads this fixture.
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: []byte("reservation")}}); !ok || err != nil {
					t.Fatalf("fixture could not insert competing topology reservation: %t %v", ok, err)
				}
			}
			if _, err := store.RetireNode(ctx, request.Node); !errors.Is(err, ErrConflict) {
				t.Fatalf("retirement ignored changed precondition: %v", err)
			}
			admission, err := store.NodeAdmission(ctx, request.Node)
			if err != nil || admission.Retired {
				t.Fatalf("unsafe retirement mutated durable state: %+v %v", admission, err)
			}
		})
	}
}

func TestRetiredDynamicNodeCannotClaimAnEmptyCellButReplaysLayout(t *testing.T) {
	ctx := context.Background()
	store, source, _ := setupTopology(t, authoritykv.NewMemory())
	request := mesh.NodeAddRequest{Node: "three", Cell: "west", Zone: "new-zone"}
	if _, err := store.AddNode(ctx, request); err != nil {
		t.Fatal(err)
	}
	member := testMember(request.Node, request.Cell, "empty-owner")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	assignments := topologyAssignments(10, request.Node)
	assignments[0].Zone = request.Zone
	enter := mesh.TopologyPlan{ID: "empty-cell-reassignment", ExpectedVersion: 1, Assignments: assignments, Staged: true}
	wrongZone := enter
	wrongZone.Assignments = slices.Clone(assignments)
	wrongZone.Assignments[0].Zone = "wrong-zone"
	if _, err := store.ApplyTopology(ctx, wrongZone); !errors.Is(err, ErrConflict) {
		t.Fatalf("store accepted a dynamic assignment in the wrong zone: %v", err)
	}
	placed, err := store.ApplyTopology(ctx, enter)
	if err != nil || placed.Version != 2 {
		t.Fatalf("assign empty cell to live member: %+v %v", placed, err)
	}
	if err := store.Detach(ctx, memberIdentity(member)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetireNode(ctx, request.Node); !errors.Is(err, ErrConflict) {
		t.Fatalf("retired assigned node after detach: %v", err)
	}
	restore := mesh.TopologyPlan{ID: "return-empty-cell", ExpectedVersion: 2, Assignments: topologyAssignments(10, source.Node)}
	if _, err := store.ApplyTopology(ctx, restore); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetireNode(ctx, request.Node); err != nil {
		t.Fatal(err)
	}
	if replay, err := store.ApplyTopology(ctx, enter); err != nil || replay.Version != placed.Version {
		t.Fatalf("old layout receipt lost after retirement: %+v %v", replay, err)
	}
	for _, staged := range []bool{false, true} {
		fresh := mesh.TopologyPlan{ID: "retired-empty-cell", ExpectedVersion: 3, Assignments: assignments, Staged: staged}
		if _, err := store.ApplyTopology(ctx, fresh); !errors.Is(err, ErrNoMember) {
			t.Fatalf("retired node assigned an empty cell staged=%t: %v", staged, err)
		}
	}
}

func TestConfiguredNodeRetirementReconcilesWithoutAnAdmission(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	store, _, _ := setupTopology(t, kv)
	placement := mesh.NodeAddRequest{Node: "static-spare", Cell: "west", Zone: "configured-zone"}
	member := testMember(placement.Node, placement.Cell, "first-boot")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetireConfiguredNode(ctx, placement); !errors.Is(err, ErrConflict) {
		t.Fatalf("retired a live configured standby: %v", err)
	}
	if err := store.Detach(ctx, memberIdentity(member)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetireNode(ctx, placement.Node); !errors.Is(err, ErrNotFound) {
		t.Fatalf("accepted an undiscovered placement: %v", err)
	}
	kv.after = func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("retirement did not commit: %t %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	}
	retired, err := store.RetireConfiguredNode(ctx, placement)
	if err != nil || !retired.Retired || retired.NodeAddRequest != placement {
		t.Fatalf("failed to confirm configured retire after lost ACK: %+v %v", retired, err)
	}
	if replayed, err := store.RetireNode(ctx, placement.Node); err != nil || replayed != retired {
		t.Fatalf("retired node required configuration on retry: %+v %v", replayed, err)
	}
	member.Incarnation = "fresh-boot"
	if err := store.Attach(ctx, member); !errors.Is(err, ErrFenced) {
		t.Fatalf("new incarnation of retired preconfigured node attached: %v", err)
	}
	if _, err := store.AddNode(ctx, placement); !errors.Is(err, ErrFenced) {
		t.Fatalf("retired preconfigured node re-registered as dynamic: %v", err)
	}
}
