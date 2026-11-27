package authority

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStandbyFailoverCurrentOperationCeiling(t *testing.T) {
	for _, count := range []int{21, 22, 128} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctx := context.Background()
			kv := &failoverFixtureKV{testKV: &testKV{Store: authoritykv.NewMemory()}}
			s, source, _ := setupTopology(t, kv)
			for range count {
				createAt(t, s, source, 8)
			}
			if err := s.Detach(ctx, source); err != nil {
				t.Fatal(err)
			}
			applied, err := kv.Store.Transact(ctx, nil, []authoritykv.Write{{
				Key: s.leasedMemberKey(source.Node), Data: []byte(source.Incarnation),
			}})
			if !applied || err != nil {
				t.Fatalf("persist previous lease evidence: %t %v", applied, err)
			}
			spare := testMember("standby", "west", "replacement")
			if err := s.Attach(ctx, spare); err != nil {
				t.Fatal(err)
			}
			kv.leasedReplacement = s.memberKey(spare.Node)
			plan := mesh.TopologyPlan{ID: "one-cell-promotion", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
			proposed, err := s.ApplyFailover(ctx, plan, source.Node, memberIdentity(spare))
			if count == 21 {
				if err != nil || proposed.Version != 2 {
					t.Fatalf("operation inside current ceiling failed: %+v %v", proposed, err)
				}
				assertTopologyVersion(t, s, 2)
			} else {
				if !errors.Is(err, ErrTopologyLimit) {
					t.Fatalf("expected known operation ceiling: %v", err)
				}
				assertTopologyVersion(t, s, 1)
			}
			actual, readErr := s.Topology(ctx)
			if readErr != nil {
				t.Fatal(readErr)
			}
			t.Logf("count=%d observed_topology=%d err=%v", count, actual.Version, err)
		})
	}
}
