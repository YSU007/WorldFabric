package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func makeAnchoredPlan(row Record, now time.Time) simulation.Plan {
	id := row.Authority.Entity
	return simulation.Plan{
		ID: "anchored", Group: "route",
		Command: entity.Command{Kind: entity.MoveAndSetComponent, Target: id, Vector: row.State.Position,
			Key: "tracking", Component: entity.Component{Public: true, Data: []byte("planned")},
			ExpectedVersion: row.State.Version, ExpectedViewVersion: row.State.ViewVersion},
		Timers: []simulation.TimedCommand{
			{At: now, Command: entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 10}}},
		},
	}
}

type anchoredPlanProofWitness struct {
	*handoffKV
	keys   []string
	checks []authoritykv.Check
}

func (kv *anchoredPlanProofWitness) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	kv.keys = append([]string(nil), keys...)
	return kv.handoffKV.GetMany(ctx, keys)
}

func (kv *anchoredPlanProofWitness) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	kv.checks = append([]authoritykv.Check(nil), checks...)
	return kv.handoffKV.TransactRevision(ctx, checks, writes)
}

func TestAnchoredPlanUsesOneProofAndPreservesTimerAndReceipt(t *testing.T) {
	ctx := context.Background()
	kv := &anchoredPlanProofWitness{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}}
	store, owner, _ := setupTopology(t, kv)
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	grant, _, err := store.CreatePendingJoin(ctx, owner, SpawnKey{Scope: "session", ID: "join"},
		entity.Spec{Kind: "player", Position: foundation.Vec2{X: 2}}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	saved := storedRecord(t, store, grant.Entity)
	protected := saved.Timers[0]
	legacy := Timer{ID: "old", Group: "route", At: now.Add(time.Second),
		Command: entity.Command{Kind: entity.Move, Target: grant.Entity, Vector: foundation.Vec2{X: 3}}}
	other := legacy
	other.Group = "construction"
	saved, err = store.Commit(ctx, owner, saved,
		Update{State: saved.State, Timers: []Timer{protected, legacy, other}})
	if err != nil {
		t.Fatal(err)
	}
	plan := makeAnchoredPlan(saved, now.Add(-time.Second)) // Already due; preserve the exact deadline.
	key := commandKey("plan:anchored", "canonical anchored plan")
	apply := func(key CommandKey, plan simulation.Plan, limit int) (Record, bool, error) {
		return store.CommitAnchoredPlan(ctx, owner, saved.Authority.Cell, key, plan, limit)
	}

	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	next, replayed, err := apply(key, plan, 3)
	if err != nil || replayed || next.Revision <= saved.Revision || next.Authority != saved.Authority ||
		next.Fencing != saved.Fencing || next.State.Position != saved.State.Position ||
		next.State.Version != saved.State.Version+1 || next.State.ViewVersion != saved.State.ViewVersion+1 ||
		string(next.State.Components["tracking"].Data) != "planned" {
		t.Fatalf("anchored apply = %+v, replayed=%t, %v", next, replayed, err)
	}
	want := []Timer{protected, other, {ID: key.Digest + "-0", Group: plan.Group,
		At: plan.Timers[0].At, Command: plan.Timers[0].Command}}
	if !reflect.DeepEqual(next.Timers, want) {
		t.Fatalf("group replacement timers = %+v want %+v", next.Timers, want)
	}
	assertReadCounts(t, kv.handoffKV, 1, 1)
	expected := []string{store.recordKey(grant.Entity), store.receiptKey(grant.Entity, key.ID),
		store.topologyKey(), store.memberKey(owner.Node)}
	got := make(map[string]int64, len(kv.checks))
	for _, check := range kv.checks {
		got[check.Key] = check.Revision
	}
	if !reflect.DeepEqual(kv.keys, expected) || len(got) != len(expected)+2 || got[expected[0]] != saved.Revision ||
		got[expected[1]] != 0 || got[expected[2]] <= 0 || got[expected[3]] <= 0 {
		t.Fatalf("snapshot or CAS lacks the state, receipt, topology or member fence: keys=%v checks=%v", kv.keys, kv.checks)
	}
	if _, found := got[expected[1]]; !found {
		t.Fatal("missing receipt absence guard")
	}
	if revision, found := got[store.eventDeadlineFenceKey()]; !found || revision != 0 {
		t.Fatal("missing deadline schema activation guard")
	}
	if revision, found := got[store.placementModeKey()]; !found || revision != 0 {
		t.Fatal("missing placement mode absence guard")
	}

	echo, replayed, err := apply(key, plan, 1)
	if err != nil || !replayed || echo.Revision != next.Revision || !reflect.DeepEqual(echo.Timers, next.Timers) {
		t.Fatalf("original digest with stale preconditions replays: %+v, replayed=%t, %v", echo, replayed, err)
	}
	assertReadCounts(t, kv.handoffKV, 2, 1)
	changed := commandKey(key.ID, "changed plan")
	if _, _, err := apply(changed, plan, 3); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("changed digest = %v", err)
	}
	assertReadCounts(t, kv.handoffKV, 3, 1)
	plan.Group = joinExpiryGroup
	if _, _, err := apply(changed, plan, 3); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("system timer group replacement = %v", err)
	}
	assertReadCounts(t, kv.handoffKV, 3, 1)
}

func TestAnchoredPlanPreconditionsAndFallbackAreReadOnly(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		edit  func(*testing.T, *Store, *handoffKV, *mesh.Identity, *simulation.Plan)
		limit int
		want  error
	}{
		{"changed anchor inside cell", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			p.Command.Vector.X++
		}, 2, ErrPlanRequiresRouting},
		{"remote", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			who.Node = "two"
		}, 2, ErrPlanRequiresRouting},
		{"stale incarnation", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			who.Incarnation = "old"
		}, 2, ErrPlanRequiresRouting},
		{"unbatchable", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			kv.batchError = authoritykv.ErrReadLimit
		}, 2, ErrPlanRequiresRouting},
		{"timer at exclusive world edge", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			p.Timers[0].Command.Vector.X = topologyBounds.Max.X
		}, 2, ErrPlanRequiresRouting},
		{"wrong full version", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			p.Command.ExpectedVersion++
		}, 2, entity.ErrVersionConflict},
		{"wrong view version", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			p.Command.ExpectedViewVersion++
		}, 2, entity.ErrVersionConflict},
		{"full timer queue", nil, 0, ErrTimerCapacity},
		{"frozen", func(t *testing.T, s *Store, kv *handoffKV, who *mesh.Identity, p *simulation.Plan) {
			freezePlanCell(t, s, kv)
		}, 2, ErrFrozen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			store, owner, _ := setupTopology(t, kv)
			start := createAt(t, store, owner, 2)
			plan := makeAnchoredPlan(start, time.Now().UTC())
			if tc.edit != nil {
				tc.edit(t, store, kv, &owner, &plan)
			}
			key := commandKey("plan:anchored", tc.name)
			kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
			if _, _, err := store.CommitAnchoredPlan(ctx, owner, start.Authority.Cell, key, plan, tc.limit); !errors.Is(err, tc.want) {
				t.Fatalf("anchored result = %v, want %v", err, tc.want)
			}
			assertReadCounts(t, kv, 1, 0)
			if hit, err := store.LookupReceipt(ctx, start.Authority.Entity, key); hit || err != nil {
				t.Fatalf("unexpected receipt = %t, %v", hit, err)
			}
			if got := storedRecord(t, store, start.Authority.Entity); got.Revision != start.Revision {
				t.Fatalf("rejected plan wrote state: %+v", got)
			}
		})
	}
}

func freezePlanCell(t *testing.T, store *Store, kv *handoffKV) {
	t.Helper()
	ctx := context.Background()
	topology, err := store.Topology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	write, err := store.geometryAdmission(topology, &topologyAdmission{ChangeID: "partition", FrozenCells: []foundation.CellID{"west"}})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{write}); err != nil || !ok {
		t.Fatalf("freeze topology = %t, %v", ok, err)
	}
}

func TestAnchoredPlanComparesMemberAndTopologyAtWrite(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	store, owner, _ := setupTopology(t, kv)
	start := createAt(t, store, owner, 2)
	plan := makeAnchoredPlan(start, time.Now().UTC())
	try := func() error {
		_, _, err := store.CommitAnchoredPlan(ctx, owner, start.Authority.Cell, commandKey("plan:anchored", "fenced"), plan, 2)
		return err
	}
	kv.before = func() {
		if err := store.Detach(ctx, owner); err != nil {
			t.Fatal(err)
		}
	}
	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	if err := try(); !errors.Is(err, ErrPlanRequiresRouting) {
		t.Fatalf("lost member result = %v", err)
	}
	if kv.batchReads != 2 || kv.writes != 1 { // Detach adds a point read for the member.
		t.Fatalf("member conflict reads=%d writes=%d", kv.batchReads, kv.writes)
	}
	if got := storedRecord(t, store, start.Authority.Entity); got.Revision != start.Revision {
		t.Fatalf("lost member plan wrote state: %+v", got)
	}

	kv = &handoffKV{Memory: authoritykv.NewMemory()}
	store, owner, _ = setupTopology(t, kv)
	start = createAt(t, store, owner, 2)
	plan = makeAnchoredPlan(start, time.Now().UTC())
	kv.before = func() { freezePlanCell(t, store, kv) }
	kv.pointReads, kv.batchReads, kv.writes = 0, 0, 0
	if err := try(); !errors.Is(err, ErrFrozen) {
		t.Fatalf("changed topology result = %v", err)
	}
	if kv.batchReads != 2 || kv.writes != 1 {
		t.Fatalf("topology conflict reads=%d writes=%d", kv.batchReads, kv.writes)
	}
	if got := storedRecord(t, store, start.Authority.Entity); got.Revision != start.Revision {
		t.Fatalf("frozen plan wrote state: %+v", got)
	}
}
