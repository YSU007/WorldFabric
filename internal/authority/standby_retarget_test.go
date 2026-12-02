package authority

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type leasedStandbyTestKV struct {
	*handoffKV
	keys     map[string]bool
	beforeTx func()
}

func (k *leasedStandbyTestKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if k.beforeTx != nil {
		before := k.beforeTx
		k.beforeTx = nil
		before()
	}
	return k.handoffKV.Memory.Transact(ctx, checks, writes)
}

func (k *leasedStandbyTestKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	value, found, err := k.handoffKV.Get(ctx, key)
	if found && k.keys[key] {
		value.LeaseID = 1
	}
	return value, found, err
}

func (k *leasedStandbyTestKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	values, err := k.handoffKV.GetMany(ctx, keys)
	for i := range values {
		if k.keys[values[i].Key] {
			values[i].LeaseID = 1
		}
	}
	return values, err
}

func TestStandbyReplacementRetainsChangeAndFindsPreparedRows(t *testing.T) {
	for _, mode := range []string{"legacy", "scoped", "revisioned"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			kv := &leasedStandbyTestKV{handoffKV: &handoffKV{Memory: authoritykv.NewMemory()}, keys: make(map[string]bool)}
			s, source, destination := setupTopology(t, kv)
			if mode == "revisioned" {
				// Seed the deployed revisioned schema. These fixtures register
				// members before the test starts.
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{
					Key: s.workSchemaKey(), Data: []byte{workSchemaV2},
				}}); !ok || err != nil {
					t.Fatalf("seed revisioned schema: %v %v", ok, err)
				}
			} else if mode == "scoped" {
				if _, err := s.EnsureWorkIndex(ctx); err != nil {
					t.Fatal(err)
				}
			}
			first := testMember("spare-a", "west", "first-generation")
			second := testMember("spare-b", "west", "second-generation")
			for _, member := range []mesh.Member{first, second} {
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
				kv.keys[s.memberKey(member.Node)] = true
			}
			plan := mesh.TopologyPlan{ID: "initial-change", ExpectedVersion: 1, Assignments: topologyAssignments(10, first.Node)}
			next := mesh.TopologyPlan{ID: "other-candidate-request", ExpectedVersion: 1, Assignments: topologyAssignments(10, second.Node)}
			records := make([]Record, standbyScopedPageSize+3)
			for i := range records {
				records[i] = addTimer(t, s, source, createAt(t, s, source, 8))
			}
			key := commandKey("preserved-receipt", "completed-before-failover")
			stored, err := s.Commit(ctx, source, records[0], Update{State: records[0].State, Timers: records[0].Timers, Key: &key})
			if err != nil {
				t.Fatal(err)
			}
			records[0] = stored
			pending := transfer(stored, destination, "failed-source-pending")
			if _, err := s.Begin(ctx, source, stored, pending); err != nil {
				t.Fatal(err)
			}

			if err := s.Detach(ctx, source); err != nil {
				t.Fatal(err)
			}
			if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{
				Key: s.leasedMemberKey(source.Node), Data: []byte(source.Incarnation),
			}}); !ok || err != nil {
				t.Fatalf("persist source lease evidence: %v %v", ok, err)
			}
			ordered := mesh.Topology{Assignments: plan.Assignments}
			canonicalTopology(&ordered)
			plan.Assignments = ordered.Assignments
			if err := s.prepareStandbyRecovery(ctx, plan, source.Node, memberIdentity(first), nil); err != nil {
				t.Fatal(err)
			}
			// Stop after one source page has moved, before either the
			// remaining rows or the topology have moved.
			for page := 0; page < 2; page++ {
				progress, revision, err := s.readStandbyRecovery(ctx, s.kv.Get)
				if err != nil || revision == 0 {
					t.Fatalf("get plan: %v %d", err, revision)
				}
				live, member, checks, err := s.standbyStepState(ctx, s.kv.Get, progress, revision, memberIdentity(first))
				if err != nil {
					t.Fatal(err)
				}
				step := progress.Scan
				if _, err := s.scanStandbyPage(ctx, live, member, &progress, checks, nil); err != nil {
					t.Fatal(err)
				}
				if step != standbyScanTarget {
					break
				}
			}
			prepared := make(map[mesh.Authority]bool)
			for _, prior := range records {
				row := storedRecord(t, s, prior.Authority.Entity)
				if row.Authority.Node == first.Node {
					prepared[prior.Authority] = true
					if prior.Authority.Entity == stored.Authority.Entity {
						ref := HandoffRef{Entity: prior.Authority.Entity, ID: pending.ID}
						outcome := wantMigrationEvidence(t, s, ref, Aborted, "terminal_stamp")
						if outcome.Revision != row.Revision {
							t.Fatalf("staged takeover did not atomically abort the old migration: %+v, %+v", outcome, row)
						}
					}

					if _, err := s.GetActive(ctx, row.Authority.Entity); !errors.Is(err, ErrFenced) {
						t.Fatalf("unpublished authority active: %v", err)
					}
				}
			}
			pageSize := standbyScopedPageSize
			if mode == "legacy" {
				pageSize = standbyPageSize
			}
			if len(prepared) != pageSize {
				t.Fatalf("initial page prepared %d rows, want %d", len(prepared), pageSize)
			}
			if _, err := s.ApplyFailover(ctx, next, source.Node, memberIdentity(second)); !errors.Is(err, ErrFrozen) {
				t.Fatalf("second candidate replaced a leased candidate: %v", err)
			}
			if err := s.Detach(ctx, memberIdentity(first)); err != nil {
				t.Fatal(err)
			}
			// The old NodeID returns just as the retarget transaction compares
			// its absence. That comparison must reject the retarget.
			returned := first
			returned.Incarnation = "candidate-rejoined"
			kv.beforeTx = func() {
				if err := s.Attach(ctx, returned); err != nil {
					t.Fatalf("reattach first candidate between read and CAS: %v", err)
				}
			}
			if _, err := s.ApplyFailover(ctx, next, source.Node, memberIdentity(second)); !errors.Is(err, ErrConflict) {
				t.Fatalf("candidate rejoin did not invalidate the retarget CAS: %v", err)
			}
			current, _, err := s.readStandbyRecovery(ctx, s.kv.Get)
			if err != nil || current.Target != memberIdentity(first) {
				t.Fatalf("rejected retarget changed the plan: %+v %v", current, err)
			}
			if err := s.Detach(ctx, memberIdentity(returned)); err != nil {
				t.Fatal(err)
			}
			topology, err := s.ApplyFailover(ctx, next, source.Node, memberIdentity(second))
			if err != nil || topology.ChangeID != plan.ID || topology.Version != 2 || topology.EffectiveGeometryVersion() != 1 {
				t.Fatalf("publish the initial change for second candidate: %+v %v", topology, err)
			}
			for _, prior := range records {
				row, err := s.GetActive(ctx, prior.Authority.Entity)
				wantEpoch := prior.Authority.Epoch + 1
				if prepared[prior.Authority] {
					wantEpoch++
				}
				if err != nil || identity(row.Authority) != memberIdentity(second) || row.Authority.Epoch != wantEpoch ||
					row.Fencing == prior.Fencing || !reflect.DeepEqual(row.State, prior.State) || !reflect.DeepEqual(row.Timers, prior.Timers) {
					t.Fatalf("second candidate failed to restore row %d: %+v %v", prior.Authority.Entity, row, err)
				}
			}
			found, err := s.LookupReceipt(ctx, records[0].Authority.Entity, key)
			if err != nil || !found {
				t.Fatalf("the existing receipt did not survive: %v %v", found, err)
			}
			next.ID = plan.ID
			if replay, err := s.ApplyFailover(ctx, next, source.Node, memberIdentity(second)); err != nil || replay.Version != 2 {
				t.Fatalf("final payload receipt could not be replayed: %+v %v", replay, err)
			}
			if _, err := s.ApplyFailover(ctx, plan, source.Node, memberIdentity(first)); !errors.Is(err, ErrConflict) {
				t.Fatalf("former candidate replay accepted a different assignment: %v", err)
			}
		})
	}
}
