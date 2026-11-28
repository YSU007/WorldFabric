package meshnode

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type anchoredPlanFaultKV struct {
	*prepareTestKV
	losePlanAck bool
}

func (k *anchoredPlanFaultKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := k.prepareTestKV.TransactRevision(ctx, checks, writes)
	if ok && err == nil && k.losePlanAck {
		k.losePlanAck = false
		// Even a transport error with the routing sentinel cannot induce a
		// legacy path for a transaction that might already have committed.
		return false, 0, errors.Join(authoritykv.ErrResultUnknown, authority.ErrPlanRequiresRouting)
	}
	return ok, revision, err
}

func localAnchorFixture(t *testing.T, enabled bool) (*Node, *anchoredPlanFaultKV, authority.Record) {
	t.Helper()
	kv := &anchoredPlanFaultKV{prepareTestKV: &prepareTestKV{prepareTestBackend: authoritykv.NewMemory()}}
	n := newTickFixture(t, kv)
	n.config.SimulationMode, n.config.EventAnchoredPlans, n.config.EventLimit = simulation.EventDriven, enabled, 4
	row, err := n.store.Create(context.Background(), n.identity(), entity.Spec{
		Kind: "troop", Position: foundation.Vec2{X: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.install(row); err != nil {
		t.Fatal(err)
	}
	kv.exactReads.Store(0)
	kv.pointReads.Store(0)
	kv.casAttempts.Store(0)
	return n, kv, row
}

func nodeAnchorPlan(row authority.Record, name string, kind entity.CommandKind, at foundation.Vec2) simulation.Plan {
	return simulation.Plan{ID: name, Group: "route",
		Command: entity.Command{Kind: kind, Target: row.Authority.Entity, Vector: at,
			Key: "march", Component: entity.Component{Public: true, Data: []byte(name)},
			ExpectedVersion: row.State.Version, ExpectedViewVersion: row.State.ViewVersion},
	}
}

func TestEventAnchoredPlansIngressReadParity(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		fast        bool
		wantReads   int32
		wantCommits uint64
	}{
		{"original", false, 3, 0},
		{"anchored", true, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, kv, start := localAnchorFixture(t, tc.fast)
			id := start.Authority.Entity
			plan := nodeAnchorPlan(start, "launch", entity.MoveAndSetComponent, start.State.Position)
			if err := n.SubmitPlan(ctx, plan); err != nil {
				t.Fatal(err)
			}
			reads, point, writes := kv.exactReads.Load(), kv.pointReads.Load(), kv.casAttempts.Load()
			if reads != tc.wantReads || (tc.fast && point != 0) || writes != 1 ||
				n.load.anchoredPlanWrites.Load() != tc.wantCommits {
				t.Fatalf("plan reads=%d, point=%d writes=%d counters=%d", reads, point, writes, n.load.anchoredPlanWrites.Load())
			}
			after := readTickMover(t, n, id)
			if after.State.Position != start.State.Position || after.Authority != start.Authority ||
				after.Fencing != start.Fencing || after.State.Version != start.State.Version+1 ||
				string(after.State.Components["march"].Data) != "launch" {
				t.Fatalf("durable result = %+v", after)
			}
			// A normal command with the same external ID uses an independent receipt.
			cmd := entity.Command{Target: id, Kind: entity.SetComponent, Key: "separate", Component: entity.Component{Data: []byte("ordinary")}}
			if _, err := n.Command(ctx, mesh.CommandRequest{ID: plan.ID, Command: cmd}); err != nil {
				t.Fatal(err)
			}
			version := readTickMover(t, n, id).Revision
			if err := n.SubmitPlan(ctx, plan); err != nil {
				t.Fatalf("identical plan with stale preconditions failed: %v", err)
			}
			plan.Command.Component.Data = []byte("changed keyed plan")
			if err := n.SubmitPlan(ctx, plan); !errors.Is(err, authority.ErrOperationConflict) {
				t.Fatalf("changed plan error = %v", err)
			}
			if got := readTickMover(t, n, id); got.Revision != version || string(got.State.Components["separate"].Data) != "ordinary" {
				t.Fatalf("command and plan receipts interfered: %+v", got)
			}
		})
	}
}

func TestEventAnchoredPlansFallbackPreservesMovementAndWorldBounds(t *testing.T) {
	ctx := context.Background()
	n, kv, start := localAnchorFixture(t, true)
	plan := nodeAnchorPlan(start, "move-anchor", entity.MoveAndSetComponent, foundation.Vec2{X: 3})
	if err := n.SubmitPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if n.load.anchoredPlanFallbacks.Load() != 1 || n.load.anchoredPlanWrites.Load() != 0 || kv.casAttempts.Load() != 1 {
		t.Fatalf("position-changing plan did not complete only once on the original path")
	}
	moved := readTickMover(t, n, start.Authority.Entity)
	if moved.State.Position != plan.Command.Vector || moved.State.ViewVersion != start.State.ViewVersion+1 ||
		moved.Fencing != start.Fencing || moved.Authority != start.Authority {
		t.Fatalf("ordinary same-cell move result = %+v", moved)
	}
	bad := nodeAnchorPlan(moved, "world-edge", entity.MoveAndSetComponent, n.config.Bounds.Max)
	if err := n.SubmitPlan(ctx, bad); !errors.Is(err, world.ErrOutOfWorld) {
		t.Fatalf("exclusive bounds result = %v", err)
	}
	if n.load.anchoredPlanFallbacks.Load() != 1 || kv.casAttempts.Load() != 1 {
		t.Fatal("invalid world position reached storage")
	}
}

func TestEventAnchoredPlansRemoteUsesExistingPeerPath(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 1)
	owner, ingress := fixture.nodes[0], fixture.nodes[1]
	owner.config.SimulationMode, owner.config.EventLimit = simulation.EventDriven, 4
	ingress.config.SimulationMode, ingress.config.EventAnchoredPlans, ingress.config.EventLimit = simulation.EventDriven, true, 4
	start := fixture.before[0]
	plan := nodeAnchorPlan(start, "remote", entity.MoveAndSetComponent, start.State.Position)
	if err := ingress.SubmitPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if fixture.peerRequests.Load() != 1 || ingress.load.anchoredPlanWrites.Load() != 0 {
		t.Fatal("remote owner was not reached through a single ordinary peer request")
	}
	current := readTickMover(t, owner, start.Authority.Entity)
	if current.Authority != start.Authority || current.Fencing != start.Fencing ||
		string(current.State.Components["march"].Data) != "remote" || current.State.Version != start.State.Version+1 {
		t.Fatalf("remote canonical state = %+v", current)
	}
}

func TestEventAnchoredPlansUnknownDoesNotFallback(t *testing.T) {
	ctx := context.Background()
	n, kv, start := localAnchorFixture(t, true)
	plan := nodeAnchorPlan(start, "lost", entity.SetComponent, start.State.Position)
	kv.losePlanAck = true
	if err := n.SubmitPlan(ctx, plan); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown acknowledgement = %v", err)
	}
	if kv.exactReads.Load() != 1 || kv.casAttempts.Load() != 1 || n.load.anchoredPlanFallbacks.Load() != 0 ||
		n.load.anchoredPlanErrors.Load() != 1 {
		t.Fatal("unknown outcome retried or entered ordinary route")
	}
	if err := n.SubmitPlan(ctx, plan); err != nil {
		t.Fatalf("idempotent retry did not read committed receipt: %v", err)
	}
	if got := readTickMover(t, n, start.Authority.Entity); got.State.Version != start.State.Version+1 ||
		kv.casAttempts.Load() != 1 || n.load.anchoredPlanReplays.Load() != 1 {
		t.Fatalf("unknown result did not commit exactly once: %+v", got)
	}
}

func TestEventAnchoredPlansNeedsDurableEventWorker(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}}
	config := mesh.Config{World: "world", Space: "space", Bounds: bounds,
		Assignments: []mesh.Assignment{{Node: "node", Cell: "cell", Bounds: bounds}},
		Secret:      "node-token", ClientToken: "client-token", ChunkSize: 4, IndexSize: 4,
		TickInterval: time.Second, CacheMaxAge: time.Second, EventLimit: 4, HistoryLimit: 4, CacheLimit: 4,
		SimulationMode: simulation.EventDriven, EventAnchoredPlans: true,
	}
	if _, err := config.Layout(); err != nil {
		t.Fatalf("mesh configuration should allow a later -store override: %v", err)
	}
	if _, err := New(context.Background(), config, "node", "http://localhost", "", nil); !errors.Is(err, ErrPersistentMode) {
		t.Fatalf("non-durable anchored plan config: %v", err)
	}
	for _, mode := range []simulation.Mode{"", simulation.FixedTick, simulation.Hybrid} {
		config.SimulationMode = mode
		if _, err := config.Layout(); err == nil {
			t.Fatalf("accepted anchored plans in %q mode", mode)
		}
	}
}
