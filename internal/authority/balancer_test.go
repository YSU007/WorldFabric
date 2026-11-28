package authority

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestBalancerPreferenceAndIncarnation(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: newBalanceTestKV()}
	s, _, _ := setupTopology(t, kv)
	preferred := testMember("scheduler-a", "scheduler-a", "first")
	fallback := testMember("scheduler-b", "scheduler-b", "first")
	attachBalanceMember(t, s, fallback, 1)
	kv.arm(func() { attachBalanceMember(t, s, preferred, 2) }, nil)
	if token, err := s.TryAcquireBalancer(ctx, memberIdentity(fallback), preferred.Node); err != nil || token != nil {
		t.Fatalf("fallback raced a fresh preferred member = %v, %v", token, err)
	}
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("claim before reply loss = %v, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	if token, err := s.TryAcquireBalancer(ctx, memberIdentity(preferred), preferred.Node); !errors.Is(err, authoritykv.ErrResultUnknown) || token != nil {
		t.Fatalf("unknown claim result = %v, %v", token, err)
	}
	first := acquireBalanceRole(t, s, preferred, preferred)
	if err := s.Detach(ctx, memberIdentity(preferred)); err != nil {
		t.Fatal(err)
	}
	second := acquireBalanceRole(t, s, fallback, preferred)
	if first.role == second.role {
		t.Fatalf("replacement must have a new role revision: %v", second.role)
	}
	if err := s.AttachLeased(ctx, preferred, 4); !errors.Is(err, ErrFenced) {
		t.Fatalf("same incarnation reattached = %v", err)
	}
	preferred.Incarnation = "second"
	attachBalanceMember(t, s, preferred, 4)
	if token, err := s.TryAcquireBalancer(ctx, memberIdentity(preferred), preferred.Node); err != nil || token != nil {
		t.Fatalf("returning preferred member displaced live incumbent = %v, %v", token, err)
	}
	old := fallback
	fallback.Incarnation = "second"
	attachBalanceMember(t, s, fallback, 5)
	if token, err := s.TryAcquireBalancer(ctx, memberIdentity(old), preferred.Node); !errors.Is(err, ErrNoMember) || token != nil {
		t.Fatalf("superseded incarnation acquired role = %v, %v", token, err)
	}
	_ = acquireBalanceRole(t, s, preferred, preferred)
}

func TestBalancerFencesInitialTopologyTransactions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		staged    bool
		dropClaim bool
	}{
		{name: "atomic/member"},
		{name: "atomic/claim", dropClaim: true},
		{name: "staged/member", staged: true},
		{name: "staged/claim", staged: true, dropClaim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv := &testKV{Store: newBalanceTestKV()}
			s, source, _ := setupTopology(t, kv)
			// The scheduler is not a plan target. Target-member comparisons
			// cannot accidentally cover the scheduler member fence.
			scheduler := testMember("scheduler", "scheduler", "first")
			attachBalanceMember(t, s, scheduler, 1)
			token := acquireBalanceRole(t, s, scheduler, scheduler)
			plan := mesh.TopologyPlan{ID: "balanced-change", ExpectedVersion: 1, Assignments: topologyAssignments(8, source.Node), Staged: tc.staged}
			kv.arm(func() {
				if tc.dropClaim {
					testWriteBalanceRole(t, s, []authoritykv.Check{token.role}, authoritykv.Write{Key: token.role.Key, Delete: true})
					return
				}
				scheduler.Incarnation = "second"
				attachBalanceMember(t, s, scheduler, 2)
			}, nil)
			if _, err := s.ApplyBalancedTopology(ctx, token, plan); !errors.Is(err, ErrConflict) && !errors.Is(err, ErrFenced) {
				t.Fatalf("stale proposal = %v", err)
			}
			assertTopologyVersion(t, s, 1)
			if _, err := s.TopologyProgress(ctx); !errors.Is(err, ErrNotFound) {
				t.Fatalf("stale proposal reserved topology = %v", err)
			}
			if _, found, err := s.readTopologyReceipt(ctx, plan.ID); err != nil || found {
				t.Fatalf("stale plan has a receipt = %v, %v", found, err)
			}
			if got, err := s.ApplyTopology(ctx, plan); err != nil || got.Version != 2 {
				t.Fatalf("manual plan = %+v, %v", got, err)
			}
		})
	}
}

func TestBalancerAdmittedTopologyOutlivesRole(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: newBalanceTestKV()}
	s, source, _ := setupTopology(t, kv)
	scheduler := testMember("scheduler", "scheduler", "first")
	attachBalanceMember(t, s, scheduler, 1)
	token := acquireBalanceRole(t, s, scheduler, scheduler)
	plan := mesh.TopologyPlan{ID: "durably-admitted", ExpectedVersion: 1, Assignments: topologyAssignments(8, source.Node), Staged: true}
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("reserve before loss = %v, %v", ok, err)
		}
		cancel()
		return false, authoritykv.ErrResultUnknown
	})
	if _, err := s.ApplyBalancedTopology(request, token, plan); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost reservation reply = %v", err)
	}
	if got, err := s.TopologyProgress(ctx); err != nil || got.ID != plan.ID {
		t.Fatalf("progress = %+v, %v", got, err)
	}
	if err := s.Detach(ctx, memberIdentity(scheduler)); err != nil {
		t.Fatal(err)
	}
	testWriteBalanceRole(t, s, []authoritykv.Check{token.role}, authoritykv.Write{Key: token.role.Key, Delete: true})
	if got, completed, err := s.ResumeTopology(ctx); err != nil || !completed || got.ChangeID != plan.ID || got.Version != 2 {
		t.Fatalf("leaderless topology recovery = %+v, %v, %v", got, completed, err)
	}
	if got, err := s.ApplyBalancedTopology(ctx, token, plan); err != nil || got.ChangeID != plan.ID || got.Version != 2 {
		t.Fatalf("replay after role loss = %+v, %v", got, err)
	}
}

func TestMeasuredStagedTopologyRequiresOriginalStorageRevision(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: newBalanceTestKV()}
	s, source, _ := setupTopology(t, kv)
	member, err := s.Member(ctx, source.Node)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := s.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	row, found, err := kv.Get(ctx, s.topologyKey())
	if err != nil || !found || row.Revision != initial.Revision {
		t.Fatalf("topology proof fixture: row=%+v found=%t err=%v", row, found, err)
	}
	plan := mesh.TopologyPlan{
		ID: "same-layout-new-revision", ExpectedVersion: initial.Topology.Version, Staged: true,
		Assignments: topologyAssignments(8, source.Node),
	}
	kv.arm(func() {
		// A completed admission and cancellation can leave the layout
		// unchanged but invalidate the exact observation used for planning.
		ok, err := kv.Store.Transact(ctx, []authoritykv.Check{{Key: row.Key, Revision: row.Revision}},
			[]authoritykv.Write{{Key: row.Key, Data: row.Data}})
		if err != nil || !ok {
			t.Fatalf("republish topology fixture: ok=%t err=%v", ok, err)
		}
	}, nil)
	if _, err := s.ApplyMeasuredTopology(ctx, nil, plan, initial.Revision, []mesh.Member{member}); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale measured proposal admitted: %v", err)
	}
	revised, err := s.TopologyState(ctx)
	if err != nil || revised.Revision <= initial.Revision || revised.Topology.Version != initial.Topology.Version {
		t.Fatalf("stale proposal changed public layout: state=%+v err=%v", revised, err)
	}
	if _, err := s.TopologyProgress(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale report left a durable reservation: %v", err)
	}
	if _, found, err := s.readTopologyReceipt(ctx, plan.ID); err != nil || found {
		t.Fatalf("stale report left a receipt: found=%t err=%v", found, err)
	}
	if live, err := s.ApplyMeasuredTopology(ctx, nil, plan, revised.Revision, []mesh.Member{member}); err != nil || live.Version != revised.Topology.Version+1 {
		t.Fatalf("current proof failed to admit staged plan: layout=%+v err=%v", live, err)
	}
}

func attachBalanceMember(t *testing.T, s *Store, member mesh.Member, lease int64) {
	t.Helper()
	if err := s.AttachLeased(context.Background(), member, lease); err != nil {
		t.Fatal(err)
	}
}

func acquireBalanceRole(t *testing.T, s *Store, actor, preferred mesh.Member) *BalanceAuthority {
	t.Helper()
	token, err := s.TryAcquireBalancer(context.Background(), memberIdentity(actor), preferred.Node)
	if err != nil || token == nil {
		t.Fatalf("acquire balance role = %v, %v", token, err)
	}
	return token
}

func testWriteBalanceRole(t *testing.T, s *Store, checks []authoritykv.Check, write authoritykv.Write) {
	t.Helper()
	if ok, err := s.kv.Transact(context.Background(), checks, []authoritykv.Write{write}); err != nil || !ok {
		t.Fatalf("write balance role = %v, %v", ok, err)
	}
}

// balanceTestKV preserves etcd lease metadata in Memory. Tests explicitly
// control deletions and identity replacements on either side of each CAS.
type balanceTestKV struct {
	memory *authoritykv.Memory
	mu     sync.Mutex
	leases map[string]int64
}

func newBalanceTestKV() *balanceTestKV {
	return &balanceTestKV{memory: authoritykv.NewMemory(), leases: make(map[string]int64)}
}

func (kv *balanceTestKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	value, found, err := kv.memory.Get(ctx, key)
	value.LeaseID = kv.leases[key]
	return value, found, err
}

func (kv *balanceTestKV) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	values, err := kv.memory.List(ctx, prefix)
	for i := range values {
		values[i].LeaseID = kv.leases[values[i].Key]
	}
	return values, err
}

func (kv *balanceTestKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	plain := slices.Clone(writes)
	for i := range plain {
		plain[i].LeaseID = 0
	}
	ok, err := kv.memory.Transact(ctx, checks, plain)
	if ok && err == nil {
		for _, write := range writes {
			if write.LeaseID == 0 {
				delete(kv.leases, write.Key)
			} else {
				kv.leases[write.Key] = write.LeaseID
			}
		}
	}
	return ok, err
}
