package authority

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type standbyProbeTestKV struct {
	*stickyStandbyFaultKV
	sourceKey     string
	beforeReserve func()
}

func (b *standbyProbeTestKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if b.beforeReserve != nil && slices.ContainsFunc(writes, func(write authoritykv.Write) bool {
		return write.Delete && write.Key == b.sourceKey
	}) {
		before := b.beforeReserve
		b.beforeReserve = nil
		before()
	}
	return b.stickyStandbyFaultKV.Transact(ctx, checks, writes)
}

func TestNativeStandbyProbeFencesObservedLease(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	for _, scenario := range []string{"lost reservation acknowledgement", "stale live registration", "stale historical registration",
		"registration replaced before CAS", "already absent"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			etcd, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			backend := &standbyProbeTestKV{stickyStandbyFaultKV: &stickyStandbyFaultKV{Etcd: etcd}}
			source, target := testMember("one", "west", "source"), testMember("spare", "west", "successor")
			nonce, err := newFence()
			if err != nil {
				t.Fatal(err)
			}
			store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend,
				"standby-probe-"+nonce, stickyBoundaryShape(), []mesh.Standby{{Node: target.Node, Cell: target.Cell}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
				t.Fatal(err)
			}
			attach := func(member mesh.Member) authoritykv.Lease {
				t.Helper()
				lease, err := etcd.GrantLease(ctx, 30)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.AttachLeased(ctx, member, lease.ID); err != nil {
					t.Fatal(err)
				}
				return lease
			}
			oldLease := attach(source)
			attach(target)
			former, successor := memberIdentity(source), memberIdentity(target)
			row := createMover(t, store, former, 2)
			staleWriter, err := store.PrepareMotion(ctx, former)
			if err != nil {
				t.Fatal(err)
			}
			plan := mesh.TopologyPlan{ID: "probed-failover", ExpectedVersion: 1, Assignments: topologyAssignments(10, target.Node)}
			observed, err := store.ObserveLeasedMember(ctx, source.Node)
			if err != nil || observed.Member != source {
				t.Fatalf("observe source: %+v %v", observed.Member, err)
			}
			switch scenario {
			case "stale live registration", "stale historical registration":
				replacement := source
				replacement.Incarnation = "new-source"
				attach(replacement)
				if scenario == "stale historical registration" {
					if err := store.Detach(ctx, memberIdentity(replacement)); err != nil {
						t.Fatal(err)
					}
				}
				_, early, err := store.ApplyFailoverAfterProbe(ctx, plan, observed, successor)
				if early || !errors.Is(err, ErrFenced) {
					t.Fatalf("stale registration was accepted: early=%t err=%v", early, err)
				}
				if topology, err := store.Topology(ctx); err != nil || topology.Version != 1 {
					t.Fatalf("stale observation changed topology: %+v %v", topology, err)
				}
				if scenario == "stale live registration" {
					if current, err := store.Member(ctx, source.Node); err != nil || current != replacement {
						t.Fatalf("stale request deleted replacement: %+v %v", current, err)
					}
				}
			case "registration replaced before CAS":
				replacement := source
				replacement.Incarnation = "replaced-before-fence"
				backend.sourceKey = store.memberKey(source.Node)
				backend.beforeReserve = func() { attach(replacement) }
				_, early, err := store.ApplyFailoverAfterProbe(ctx, plan, observed, successor)
				if backend.beforeReserve != nil || early || !errors.Is(err, ErrConflict) {
					t.Fatalf("reservation missed replacement: early=%t err=%v", early, err)
				}
				if current, err := store.Member(ctx, source.Node); err != nil || current != replacement {
					t.Fatalf("raced reservation deleted replacement: %+v %v", current, err)
				}
				if _, revision, err := store.readStandbyRecovery(ctx, store.kv.Get); err != nil || revision != 0 {
					t.Fatalf("rejected CAS created progress: revision=%d err=%v", revision, err)
				}
			case "already absent":
				if err := store.Detach(ctx, former); err != nil {
					t.Fatal(err)
				}
				if _, err := store.ObserveLeasedMember(ctx, source.Node); !errors.Is(err, ErrNoMember) {
					t.Fatalf("absence observation: %v", err)
				}
				topology, early, err := store.ApplyFailoverAfterProbe(ctx, plan, observed, successor)
				if err != nil || early || topology.Version != 2 {
					t.Fatalf("already absent recovery: early=%t topology=%d err=%v", early, topology.Version, err)
				}
			case "lost reservation acknowledgement":
				if _, err := store.ApplyFailover(ctx, plan, source.Node, successor); !errors.Is(err, ErrConflict) {
					t.Fatalf("original absence path admitted a live lease: %v", err)
				}
				backend.dropAfter = store.standbyRecoveryKey()
				_, early, err := store.ApplyFailoverAfterProbe(ctx, plan, observed, successor)
				if early || !errors.Is(err, authoritykv.ErrResultUnknown) {
					t.Fatalf("unknown reservation inferred success: early=%t err=%v", early, err)
				}
				if _, err := store.Member(ctx, source.Node); !errors.Is(err, ErrNoMember) {
					t.Fatalf("atomic fence left source member present: %v", err)
				}
				if err := etcd.KeepAlive(ctx, oldLease.ID); err != nil {
					t.Fatalf("early fence revoked the underlying lease: %v", err)
				}
				if _, applied, err := staleWriter.TryCommitPageGuarded(ctx, []Record{row}, time.Now(), time.Second, nil); applied || err != nil {
					t.Fatalf("cached old writer escaped the compare: applied=%t err=%v", applied, err)
				}
				if _, err := store.PrepareMotion(ctx, successor); !errors.Is(err, ErrFenced) {
					t.Fatalf("successor wrote before topology publication: %v", err)
				}
				topology, early, err := store.ApplyFailoverAfterProbe(ctx, plan, observed, successor)
				if err != nil || !early || topology.Version != 2 || topology.ChangeID != plan.ID {
					t.Fatalf("reservation replay: early=%t topology=%+v err=%v", early, topology, err)
				}
				_, early, err = store.ApplyFailoverAfterProbe(ctx, plan, observed, successor)
				if err != nil || !early {
					t.Fatalf("published receipt lost early fence proof: early=%t err=%v", early, err)
				}
				current, err := store.GetActive(ctx, row.Authority.Entity)
				if err != nil || current.Authority.Epoch != row.Authority.Epoch+1 ||
					identity(current.Authority) != successor || current.Fencing == row.Fencing {
					t.Fatalf("published authority mismatch: %+v %v", current.Authority, err)
				}
				if _, err := store.Commit(ctx, successor, current, Update{State: current.State}); err != nil {
					t.Fatalf("published successor could not write: %v", err)
				}
				if err := store.AttachLeased(ctx, source, oldLease.ID); !errors.Is(err, ErrFenced) {
					t.Fatalf("retired old incarnation was admitted again: %v", err)
				}
			}
		})
	}
}
