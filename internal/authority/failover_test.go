package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestFailoverChecksAbsentSourceAtCommit(t *testing.T) {
	ctx := context.Background()
	kv := &failoverFixtureKV{testKV: &testKV{Store: authoritykv.NewMemory()}}
	s, source, _ := setupTopology(t, kv)
	r := createAt(t, s, source, 8)
	spare := testMember("standby", "west", "boot-spare")
	if err := s.Attach(ctx, spare); err != nil {
		t.Fatal(err)
	}
	kv.leasedReplacement = s.memberKey(spare.Node)
	replacement := memberIdentity(spare)
	plan := mesh.TopologyPlan{ID: "automatic-failover", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}

	if _, err := s.ApplyFailover(ctx, plan, source.Node, replacement); !errors.Is(err, ErrConflict) {
		t.Fatalf("live source accepted: %v", err)
	}
	if err := s.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyFailover(ctx, plan, source.Node, replacement); !errors.Is(err, ErrConflict) {
		t.Fatalf("source without leased registration evidence accepted: %v", err)
	}
	// The memory fixture supplies the membership metadata without a clock.
	// Live lease issuance and deletion are covered through the etcd adapter.
	if ok, err := kv.Store.Transact(ctx, nil, []authoritykv.Write{{
		Key: s.leasedMemberKey(source.Node), Data: []byte(source.Incarnation),
	}}); err != nil || !ok {
		t.Fatalf("create prior lease evidence: %t %v", ok, err)
	}
	changedGeometry := plan
	changedGeometry.Assignments = topologyAssignments(9, spare.Node)
	if _, err := s.ApplyFailover(ctx, changedGeometry, source.Node, replacement); !errors.Is(err, ErrConflict) {
		t.Fatalf("automatic plan changed Cell geometry: %v", err)
	}
	restarted := testMember(source.Node, "west", "boot-next")
	kv.arm(func() {
		if err := s.Attach(ctx, restarted); err != nil {
			t.Fatal(err)
		}
	}, nil)
	if _, err := s.ApplyFailover(ctx, plan, source.Node, replacement); !errors.Is(err, ErrConflict) {
		t.Fatalf("source re-registered between read and topology commit: %v", err)
	}
	assertTopologyVersion(t, s, 1)
	if unaffected := storedRecord(t, s, r.Authority.Entity); unaffected.Authority != r.Authority || unaffected.Revision != r.Revision {
		t.Fatalf("failed comparison changed the entity authority")
	}
	if err := s.Detach(ctx, memberIdentity(restarted)); err != nil {
		t.Fatal(err)
	}
	got, err := s.ApplyFailover(ctx, plan, source.Node, replacement)
	if err != nil || got.Version != 2 {
		t.Fatalf("same-cell failover = %+v %v", got, err)
	}
	replayed, err := s.ApplyFailover(ctx, plan, source.Node, replacement)
	if err != nil || replayed.Version != got.Version {
		t.Fatalf("failover retry changed topology: %+v %v", replayed, err)
	}
	if current := storedRecord(t, s, r.Authority.Entity); identity(current.Authority) != replacement ||
		current.Authority.Epoch != r.Authority.Epoch+1 || current.State.Version != r.State.Version || current.Fencing == r.Fencing {
		t.Fatal("automatic CAS did not atomically fence authority and preserve state")
	}
}

type failoverFixtureKV struct {
	*testKV
	leasedReplacement string
}

func (k *failoverFixtureKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	value, found, err := k.Store.Get(ctx, key)
	if found && key == k.leasedReplacement {
		value.LeaseID = 1
	}
	return value, found, err
}
