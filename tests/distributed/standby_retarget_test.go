package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestAutomaticStandbyRetargetsLargeCellAfterCandidateKill(t *testing.T) {
	const firstNode, nextNode foundation.NodeID = "spare-west", "spare-west-next"
	const replacementZone = "west-other-zone"
	f := newLargeStandbyFixtureWithConfig(t, func(config *mesh.Config) {
		config.Standby = append(config.Standby, mesh.Standby{Node: nextNode, Cell: "west", Zone: replacementZone})
	})
	cohortMember := f.before[0].Authority
	checkpoint := haCommand(cohortMember.Entity, "retarget-checkpoint", "checkpoint", "acknowledged")
	requireAuthority(t, f.awaitCommand(f.west, checkpoint), cohortMember.Entity, cohortMember.Node, cohortMember.Epoch)
	f.before[0] = failoverRecord(t, f.ctx, f.store, cohortMember.Entity)
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(f.config.World, f.config.Space))) + "/"

	addresses := authorityAddresses(t, 2)
	firstEndpoint, nextEndpoint := "http://"+addresses[0], "http://"+addresses[1]
	firstGate := startEtcdPutGate(t, f.authorityCluster.store, "/standby-recovery", 3, false)
	first := f.startStandbyWorker("retarget-first", firstNode, addresses[0], firstGate.endpoint)
	firstMember := f.standbyMemberAt(firstNode, firstEndpoint)
	firstGate.armed.Store(true)
	f.westProcess.stop()
	waitForStandbyGate(t, f.ctx, firstGate)
	staged := f.requireLargeCellStage(prefix, firstMember, true)
	var pageRevision int64
	for _, row := range staged {
		if row.Authority.Node != firstNode {
			continue
		}
		if pageRevision == 0 {
			pageRevision = row.Revision
		}
		if row.Revision != pageRevision {
			t.Fatalf("candidate prepared rows in more than one transaction: %d and %d", pageRevision, row.Revision)
		}
	}
	progress, found, err := f.kv.Get(f.ctx, prefix+"standby-recovery")
	if err != nil || !found || pageRevision == 0 || progress.Revision != pageRevision {
		t.Fatalf("candidate must stage one atomic page with its cursor: records=%d progress=%d found=%t err=%v",
			pageRevision, progress.Revision, found, err)
	}
	original := requireStandbyReservation(t, f, prefix, firstNode)

	nextGate := startEtcdPutGate(t, f.authorityCluster.store, "/topology", 0, false)
	nextGate.armed.Store(true)
	f.startStandbyWorker("retarget-next", nextNode, addresses[1], nextGate.endpoint)
	nextMember := f.standbyMemberAt(nextNode, nextEndpoint)
	f.requireCandidateCannotPreempt(nextMember, firstNode, original.ID, prefix)

	killedAt := time.Now()
	first.stop()
	waitFor(t, f.ctx, "the killed candidate's etcd lease expires", func(ctx context.Context) error {
		_, err := f.store.Member(ctx, firstNode)
		if errors.Is(err, authority.ErrNoMember) {
			return nil
		}
		return fmt.Errorf("first candidate remains observable: %v", err)
	})
	expiredAt := time.Now()
	waitForStandbyGate(t, f.ctx, nextGate)
	replacement := requireStandbyReservation(t, f, prefix, nextNode)
	if replacement.ID != original.ID {
		t.Fatalf("retargeted plan replaced ChangeID %q with %q", original.ID, replacement.ID)
	}
	t.Logf("first candidate kill to observed lease expiry: %s, expiry to replacement publish attempt: %s",
		expiredAt.Sub(killedAt), time.Since(expiredAt))

	f.startStandbyWorker("retarget-first-rejoined", firstNode, addresses[0], f.authorityCluster.store)
	rejoined := f.standbyMemberAt(firstNode, firstEndpoint)
	if rejoined.Incarnation == firstMember.Incarnation {
		t.Fatal("previous candidate rejoined with the expired incarnation")
	}
	f.requireCandidateCannotPreempt(rejoined, nextNode, original.ID, prefix)

	// Both candidates remain out of routing under the still-published old
	// layout, even when the replacement has already prepared every row.
	for _, endpoint := range []string{firstEndpoint, nextEndpoint} {
		err := mesh.Call(f.ctx, f.client, endpoint, "/internal/v1/replica", f.config.Secret,
			mesh.ReplicaRequest{Bounds: authorityRegion(f.positions[cohortMember.Entity])}, nil)
		if !httpStatus(err, http.StatusConflict) {
			t.Fatalf("inactive candidate published replicas: %v", err)
		}
	}
	if _, err := f.store.GetActive(f.ctx, cohortMember.Entity); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("active read returned an unpublished authority: %v", err)
	}
	readyToPublish := time.Now()
	nextGate.allow()
	topology, after := f.awaitPromotion(nextMember, staged, original.ID)
	t.Logf("release final CAS gate to published layout: %s", time.Since(readyToPublish))
	if topology.EffectiveGeometryVersion() != f.initial.EffectiveGeometryVersion() {
		t.Fatalf("retargeting changed GeometryVersion: %+v", topology)
	}
	f.awaitTopologyViews(nextEndpoint, f.positions)
	f.awaitTopologyViews(f.east, f.positions)

	for _, node := range []foundation.NodeID{cohortMember.Node, firstNode, nextNode} {
		indexPrefix := prefix + "work/v1/" + base64.RawURLEncoding.EncodeToString([]byte(node)) + "/"
		values, err := f.kv.List(f.ctx, indexPrefix)
		expected := 0
		if node == nextNode {
			expected = len(after)
		}
		if err != nil || len(values) != expected {
			t.Fatalf("work markers for %s: got %d want %d error=%v", node, len(values), expected, err)
		}
	}
	requireAuthority(t, f.awaitCommand(f.east, checkpoint), cohortMember.Entity, nextNode, after[0].Authority.Epoch)
	acknowledged := failoverRecord(t, f.ctx, f.store, cohortMember.Entity)
	if acknowledged.Revision != after[0].Revision || !reflect.DeepEqual(acknowledged.State, after[0].State) {
		t.Fatalf("replay changed the already settled checkpoint: %+v", acknowledged)
	}
	collision := haCommand(cohortMember.Entity, checkpoint.ID, "checkpoint", "different")
	if _, err := f.command(f.ctx, f.east, collision); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("new owner accepted a different payload for the original receipt: %v", err)
	}
	spawn := entity.Spec{Kind: "stale-rejoined-candidate", Position: foundation.Vec2{X: -8}}
	if err := f.call(f.ctx, firstEndpoint, "/v1/spawn", spawn, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("rejoined candidate spawned an authoritative entity: %v", err)
	}
}

func (f *largeStandbyFixture) requireCandidateCannotPreempt(candidate mesh.Member, current foundation.NodeID, changeID, prefix string) {
	f.t.Helper()
	assignments := slices.Clone(f.initial.Assignments)
	for i, assigned := range assignments {
		if assigned.Cell != candidate.Cell {
			continue
		}
		assignments[i].Node = candidate.Node
		for _, configured := range f.config.Standby {
			if configured.Node == candidate.Node {
				assignments[i].Zone = configured.Zone
				break
			}
		}
	}
	plan := mesh.TopologyPlan{ID: "contending-" + string(candidate.Node), ExpectedVersion: f.initial.Version, Assignments: assignments}
	actor := mesh.Identity{Node: candidate.Node, Incarnation: candidate.Incarnation}
	ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	if _, err := f.store.ApplyFailover(ctx, plan, "west", actor); !errors.Is(err, authority.ErrFrozen) {
		f.t.Fatalf("candidate %s preempted live %s: %v", candidate.Node, current, err)
	}
	if pending := requireStandbyReservation(f.t, f, prefix, current); pending.ID != changeID {
		f.t.Fatalf("competing candidate changed reservation: %+v", pending)
	}
}

func requireStandbyReservation(t *testing.T, f *largeStandbyFixture, prefix string, target foundation.NodeID) mesh.TopologyPlan {
	t.Helper()
	topology, err := f.store.Topology(f.ctx)
	if err != nil || topology.Version != f.initial.Version || !slices.Equal(topology.Assignments, f.initial.Assignments) {
		t.Fatalf("pending candidate altered the published layout: %+v, %v", topology, err)
	}
	raw, found, err := f.kv.Get(f.ctx, prefix+"standby-recovery")
	if err != nil || !found {
		t.Fatalf("pending standby reservation: found=%t error=%v", found, err)
	}
	var reservation struct {
		Plan   mesh.TopologyPlan `json:"plan"`
		Target mesh.Identity     `json:"target"`
	}
	if err := json.Unmarshal(raw.Data, &reservation); err != nil || reservation.Plan.ID == "" ||
		reservation.Plan.ExpectedVersion != f.initial.Version || reservation.Target.Node != target {
		t.Fatalf("pending standby reservation: %+v, %v", reservation, err)
	}
	return reservation.Plan
}

func waitForStandbyGate(t *testing.T, ctx context.Context, gate *etcdPutGate) {
	t.Helper()
	select {
	case <-gate.reached:
	case <-ctx.Done():
		t.Fatalf("standby did not reach the expected storage write: %v", ctx.Err())
	}
}
