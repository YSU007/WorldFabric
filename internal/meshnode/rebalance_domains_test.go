package meshnode

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestMeasuredRebalanceAppliesSelectedLiveStandbyZone(t *testing.T) {
	for _, test := range []struct {
		name, sourceZone string
		attachLocal      bool
		wantNode         foundation.NodeID
		wantZone         string
	}{
		{name: "same zone wins", sourceZone: "north", attachLocal: true, wantNode: "b-local", wantZone: "north"},
		{name: "unknown source zone uses lexical tie", attachLocal: true, wantNode: "a-remote", wantZone: "south"},
		{name: "only exactly attached candidate", sourceZone: "north", wantNode: "a-remote", wantZone: "south"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			node, moving := rebalanceDomainFixture(t, authoritykv.NewMemory(), test.sourceZone, test.attachLocal)
			result, err := node.Rebalance(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertRebalanceDomainAssignment(t, node, result, moving, test.wantNode, test.wantZone)
		})
	}
}

func TestMeasuredRebalanceFencesSelectedStandbyBeforeAdmission(t *testing.T) {
	for _, test := range []struct {
		name    string
		restart bool
		want    foundation.NodeID
	}{
		{name: "selected worker disappears", want: "c-local"},
		{name: "selected worker changes incarnation", restart: true, want: "b-local"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			backend := &rebalanceMembersHook{Memory: authoritykv.NewMemory()}
			node, moving := rebalanceDomainFixture(t, backend, "north", true)
			selected, err := node.store.Member(ctx, "b-local")
			if err != nil {
				t.Fatal(err)
			}
			backend.afterMembers = func(ctx context.Context) error {
				if test.restart {
					selected.Incarnation = "replacement"
					return node.store.Attach(ctx, selected)
				}
				return node.store.Detach(ctx, mesh.Identity{Node: selected.Node, Incarnation: selected.Incarnation})
			}
			if _, err := node.Rebalance(ctx); !errors.Is(err, authority.ErrFenced) || backend.afterMembers != nil {
				t.Fatalf("plan for changed selected worker returned %v", err)
			}
			assertUnchangedRebalanceDomain(t, node, moving)
			result, err := node.Rebalance(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertRebalanceDomainAssignment(t, node, result, moving, test.want, "north")
		})
	}
}

func TestMeasuredRebalanceFencesSelectedStandbyAtCAS(t *testing.T) {
	ctx := context.Background()
	backend := &rebalanceProofKV{Memory: authoritykv.NewMemory()}
	node, moving := rebalanceDomainFixture(t, backend, "north", true)
	selected, err := node.store.Member(ctx, "b-local")
	if err != nil {
		t.Fatal(err)
	}
	writes := backend.topologyWrites
	backend.beforeTopology = func(ctx context.Context) error {
		selected.Incarnation = "replacement"
		return node.store.Attach(ctx, selected)
	}
	if _, err := node.Rebalance(ctx); !errors.Is(err, authority.ErrConflict) || backend.topologyWrites != writes+1 || backend.beforeTopology != nil {
		t.Fatalf("member change at topology CAS = %v", err)
	}
	assertUnchangedRebalanceDomain(t, node, moving)
	result, err := node.Rebalance(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertRebalanceDomainAssignment(t, node, result, moving, "b-local", "north")
}

type rebalanceMembersHook struct {
	*authoritykv.Memory
	afterMembers func(context.Context) error
}

func (kv *rebalanceMembersHook) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	values, err := kv.Memory.List(ctx, prefix)
	if err != nil || kv.afterMembers == nil || !strings.HasSuffix(prefix, "/members/") {
		return values, err
	}
	after := kv.afterMembers
	kv.afterMembers = nil
	return values, after(ctx)
}

func rebalanceDomainFixture(t *testing.T, kv authoritykv.Store, zone string, attachLocal bool) (*Node, authority.Record) {
	t.Helper()
	ctx := context.Background()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 40, Y: 24}}
	remote := httptest.NewUnstartedServer(nil)
	t.Cleanup(remote.Close)
	member := mesh.Member{Node: "owner", Cell: "source", Incarnation: "boot", Endpoint: "http://" + remote.Listener.Addr().String()}
	assignments := []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds, Zone: zone}}
	config := mesh.Config{Bounds: bounds, Assignments: assignments, TickInterval: 50 * time.Millisecond, Secret: "reporter-secret",
		Standby: []mesh.Standby{
			{Node: "a-remote", Cell: "spare", Zone: "south"},
			{Node: "b-local", Cell: "spare", Zone: "north"},
			{Node: "c-local", Cell: "spare", Zone: "north"},
			{Node: "00-absent", Cell: "spare", Zone: "north"},
			{Node: "01-wrong-cell", Cell: "spare", Zone: "north"},
			{Node: "02-active-cell", Cell: "source", Zone: "north"},
		},
		BalancePolicy: &balance.Policy{MinSize: 2, MaxCells: 2, High: 10, Low: 1,
			Weights: balance.Weights{TickMS: 1, Zone: 2}},
	}
	store, err := authority.New(kv, "rebalance-domains")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureTopology(ctx, bounds, assignments); err != nil {
		t.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	attach := func(node foundation.NodeID, cell foundation.CellID) {
		t.Helper()
		if err := store.Attach(ctx, mesh.Member{Node: node, Cell: cell, Incarnation: "boot", Endpoint: "http://localhost"}); err != nil {
			t.Fatal(err)
		}
	}
	attach("a-remote", "spare")
	attach("01-wrong-cell", "elsewhere")
	attach("02-active-cell", "source")
	attach("03-unconfigured", "spare")
	if attachLocal {
		attach("c-local", "spare")
		attach("b-local", "spare")
	}
	if _, err := store.Create(ctx, mesh.Identity{Node: member.Node, Incarnation: member.Incarnation},
		entity.Spec{Kind: "npc", Position: foundation.Vec2{X: 5, Y: 10}}); err != nil {
		t.Fatal(err)
	}
	moving, err := store.Create(ctx, mesh.Identity{Node: member.Node, Incarnation: member.Incarnation},
		entity.Spec{Kind: "npc", Position: foundation.Vec2{X: 30, Y: 10}})
	if err != nil {
		t.Fatal(err)
	}
	reporter := &Node{member: member, config: config, store: store,
		cache: meshreplica.NewCache(16, time.Second), feed: meshreplica.NewFeed(member.Incarnation, 16),
		known: make(map[foundation.EntityID]knownProjection),
	}
	if err := reporter.runTick(ctx, tickCombined); err != nil {
		t.Fatal(err)
	}
	reporter.load.finishCadence(true, false, 20*time.Millisecond, time.Now(), nil)
	remote.Config.Handler = reporter.Handler()
	remote.Start()
	var proof provedLoadReport
	if err := mesh.Call(ctx, remote.Client(), member.Endpoint, provedLoadPath, config.Secret, mesh.Empty{}, &proof); err != nil ||
		proof.Actor != reporter.identity() || proof.TopologyRevision <= 0 || proof.SampledAt.IsZero() || proof.Load.Entities.Real != 2 {
		t.Fatalf("active Worker could not serve a current V4 load report: %+v, %v", proof, err)
	}
	coordinator, err := store.Member(ctx, "02-active-cell")
	if err != nil {
		t.Fatal(err)
	}
	return &Node{member: coordinator, config: config, store: store, http: remote.Client()}, moving
}

func assertRebalanceDomainAssignment(t *testing.T, node *Node, result mesh.Topology, moving authority.Record, wantNode foundation.NodeID, wantZone string) {
	t.Helper()
	if result.Version != 2 || len(result.Assignments) != 2 || result.Assignments[1].Cell != "spare" ||
		result.Assignments[1].Node != wantNode || result.Assignments[1].Zone != wantZone || result.Assignments[1].Bounds.Min.X != 20 {
		t.Fatalf("published layout = %+v, want spare on %s in zone %s", result, wantNode, wantZone)
	}
	ctx := context.Background()
	member, err := node.store.Member(ctx, wantNode)
	if err != nil {
		t.Fatal(err)
	}
	current, err := node.store.Get(ctx, moving.Authority.Entity)
	if err != nil || current.Authority.Node != wantNode || current.Authority.Cell != "spare" || current.Authority.Incarnation != member.Incarnation ||
		current.Authority.Epoch != moving.Authority.Epoch+1 || current.Fencing == moving.Fencing || current.State.Position != moving.State.Position {
		t.Fatalf("moved entity authority = %+v, %v", current, err)
	}
}

func assertUnchangedRebalanceDomain(t *testing.T, node *Node, before authority.Record) {
	t.Helper()
	ctx := context.Background()
	current, err := node.store.Topology(ctx)
	if err != nil || current.Version != 1 || len(current.Assignments) != 1 {
		t.Fatalf("a rejected plan published a split: %+v, %v", current, err)
	}
	after, err := node.store.Get(ctx, before.Authority.Entity)
	if err != nil || after.Authority != before.Authority || after.Fencing != before.Fencing || after.Revision != before.Revision {
		t.Fatalf("a rejected plan changed authority: %+v, %v", after, err)
	}
}
