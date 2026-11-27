package authority

import (
	"context"
	"fmt"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStandbyFailoverBeyondOriginalOperationCeiling(t *testing.T) {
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
			if err != nil || proposed.Version != 2 {
				t.Fatalf("promotion failed: %+v %v", proposed, err)
			}
			assertTopologyVersion(t, s, 2)
			rows, err := s.List(ctx)
			if err != nil || len(rows) != count {
				t.Fatalf("after failover: %d records, %v", len(rows), err)
			}
			for _, row := range rows {
				if identity(row.Authority) != memberIdentity(spare) || row.Authority.Epoch != 2 || row.State.Position.X != 8 {
					t.Fatalf("incomplete promotion: %+v", row)
				}
			}
			actual, readErr := s.Topology(ctx)
			if readErr != nil {
				t.Fatal(readErr)
			}
			t.Logf("count=%d observed_topology=%d err=%v", count, actual.Version, err)
		})
	}
}
