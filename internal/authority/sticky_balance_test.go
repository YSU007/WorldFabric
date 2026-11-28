package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type stickyBalanceTestKV struct {
	*stickyResizePublicationKV
	dropAfter string
}

func (k *stickyBalanceTestKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	ok, err := k.stickyResizePublicationKV.Transact(ctx, checks, writes)
	if ok && err == nil && k.dropAfter != "" && slices.ContainsFunc(writes, func(w authoritykv.Write) bool { return w.Key == k.dropAfter }) {
		k.dropAfter = ""
		return false, authoritykv.ErrResultUnknown
	}
	return ok, err
}

func openStickyBalanceTestStore(t *testing.T, kv authoritykv.Store) (*Store, mesh.Member, mesh.Member) {
	t.Helper()
	ctx := context.Background()
	store, err := OpenStickyBalanceTopology(ctx, kv, "sticky-balance-test", stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureWorkIndex(ctx); err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "balance-west")
	for _, member := range []mesh.Member{west, testMember("two", "east", "balance-east")} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	middle := testMember("three", "middle", "balance-middle")
	admitStickyResizeMember(t, store, middle)
	return store, west, middle
}

func readStickyBalanceTestJob(t *testing.T, store *Store) StickyBalanceProgress {
	t.Helper()
	job, found, err := store.StickyBalance(context.Background())
	if err != nil || !found {
		t.Fatalf("read sticky balance job: %+v found=%t err=%v", job, found, err)
	}
	return job
}

func prepareStickyBalanceTestSplit(t *testing.T, store *Store, west, middle mesh.Member) mesh.Topology {
	t.Helper()
	ctx := context.Background()
	top, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	after, err := store.StartStickyBalance(ctx, nil, stickyResizeSplit(), west.Cell, middle.Cell, top.Revision, []mesh.Member{west, middle})
	if err != nil || after.Version != top.Topology.Version+1 {
		t.Fatalf("start automatic split: %+v %v", after, err)
	}
	return after
}

func TestStickyBalanceSplitPublishesJobAndUsesKeyOrder(t *testing.T) {
	ctx := context.Background()
	kv := &stickyBalanceTestKV{stickyResizePublicationKV: &stickyResizePublicationKV{
		stickyBoundaryTestKV: &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()},
	}}
	store, west, middle := openStickyBalanceTestStore(t, kv)
	owner := memberIdentity(west)
	// Births 1, 16 and 2 have canonical lexical order of "1", "10", "2".
	var ids []foundation.EntityID
	for range 16 {
		ids = append(ids, createAt(t, store, owner, 8).Authority.Entity)
	}
	kv.dropAfter = store.topologyReceiptKey(stickyResizeSplit().ID)
	published := prepareStickyBalanceTestSplit(t, store, west, middle)
	job := readStickyBalanceTestJob(t, store)
	receipt, _, err := kv.Get(ctx, store.topologyReceiptKey(job.Plan.ID))
	if err != nil || kv.dropAfter != "" || !job.Split || job.TopologyVersion != published.Version ||
		job.Source.Bounds.Max.X != 6 || job.Target.Bounds.Min.X != 6 || job.Revision != receipt.Revision {
		t.Fatalf("split receipt and resumable job did not share the uncertain commit: %+v %+v %v", job, receipt, err)
	}
	kv.watchPrefix = store.workPrefix(west.Node)
	for _, id := range []foundation.EntityID{ids[0], ids[15], ids[1]} {
		next, found, err := store.StickyBalanceItem(ctx, job)
		if err != nil || !found || next != id || kv.pageLimit != 1 {
			t.Fatalf("next source marker for cursor %x = %x found=%t limit=%d err=%v", job.Cursor, next, found, kv.pageLimit, err)
		}
		if _, err := store.ContinueStickyBalance(ctx, nil, job, next, false); err != nil {
			t.Fatal(err)
		}
		if _, err := store.ContinueStickyBalance(ctx, nil, job, next, false); !errors.Is(err, ErrConflict) {
			t.Fatalf("stale job rewrote cursor: %v", err)
		}
		job = readStickyBalanceTestJob(t, store)
	}
	if _, err := store.ContinueStickyBalance(ctx, nil, job, ids[15], false); !errors.Is(err, ErrConflict) {
		t.Fatalf("cursor moved backward in key order: %v", err)
	}
	if got := storedRecord(t, store, ids[0]); got.Authority.Node != west.Node || got.Authority.Epoch != 1 {
		t.Fatalf("geometry publication or cursor advance rewrote authority: %+v", got)
	}
}

func TestStickyBalanceMergePersistsDrainAndCertifiesCompletion(t *testing.T) {
	ctx := context.Background()
	kv := &stickyBalanceTestKV{stickyResizePublicationKV: &stickyResizePublicationKV{
		stickyBoundaryTestKV: &stickyBoundaryTestKV{Memory: authoritykv.NewMemory()},
	}}
	store, west, middle := openStickyBalanceTestStore(t, kv)
	// Build the starting geometry without a split-reassignment job.
	if _, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit()); err != nil {
		t.Fatal(err)
	}
	top, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	row := createAt(t, store, memberIdentity(middle), 8)
	plan := stickyResizeMerge()
	kv.dropAfter = store.stickyBalanceKey()
	participants := []mesh.Member{west, middle}
	together, err := store.StartStickyBalance(ctx, nil, plan, middle.Cell, west.Cell, top.Revision, participants)
	if err != nil || together.Version != plan.ExpectedVersion || kv.dropAfter != "" {
		t.Fatalf("merge did not recover its drain reservation: %+v %v", together, err)
	}
	job := readStickyBalanceTestJob(t, store)
	if job.Split || job.Source.Node != middle.Node || job.Target.Node != west.Node || job.Target.Bounds.Max.X != 6 {
		t.Fatalf("merge did not retain both current assignments: %+v", job)
	}
	if _, found, err := kv.Get(ctx, store.topologyReceiptKey(plan.ID)); err != nil || found {
		t.Fatalf("merge published before drainage: %t %v", found, err)
	}
	if _, err := store.ContinueStickyBalance(ctx, nil, job, 0, true); !errors.Is(err, ErrStickyMergeNotDrained) {
		t.Fatalf("merge completion ignored live source row: %v", err)
	}
	if _, err := store.ContinueStickyBalance(ctx, nil, job, job.Cursor, false); err != nil {
		t.Fatalf("retry of conclusively aborted item could not rotate job revision: %v", err)
	}
	retry := readStickyBalanceTestJob(t, store)
	if retry.Revision <= job.Revision || retry.Cursor != job.Cursor {
		t.Fatalf("same-cursor retry lost cursor or did not rotate generation: %+v %+v", job, retry)
	}
	if _, err := store.Commit(ctx, memberIdentity(middle), row, Update{State: row.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	kv.dropAfter = store.topologyReceiptKey(plan.ID)
	merged, err := store.ContinueStickyBalance(ctx, nil, retry, 0, true)
	if err != nil || merged.Version != top.Topology.Version+1 || kv.dropAfter != "" {
		t.Fatalf("merge did not resolve its lost publication response: %+v %v", merged, err)
	}
	if _, found, err := store.StickyBalance(ctx); err != nil || found {
		t.Fatalf("published merge left its drain active: %t %v", found, err)
	}
	receipt, _, err := kv.Get(ctx, store.topologyReceiptKey(plan.ID))
	if err != nil || receipt.Revision <= retry.Revision {
		t.Fatalf("missing durable merge receipt: %+v %v", receipt, err)
	}
}

type scopedBalanceTestKV struct{ *balanceTestKV }

func (k *scopedBalanceTestKV) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	rows, revision, err := k.memory.ListRevision(ctx, prefix)
	for i := range rows {
		rows[i].LeaseID = k.leases[rows[i].Key]
	}
	return rows, revision, err
}

func (k *scopedBalanceTestKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	rows, err := k.memory.GetMany(ctx, keys)
	for i := range rows {
		rows[i].LeaseID = k.leases[rows[i].Key]
	}
	return rows, err
}

func TestStickyBalanceNewRoleResumesAfterStaleRoleIsFenced(t *testing.T) {
	ctx := context.Background()
	kv := &scopedBalanceTestKV{newBalanceTestKV()}
	store, west, middle := openStickyBalanceTestStore(t, kv)
	preferred := testMember("scheduler-first", "scheduler-first", "balance-first")
	fallback := testMember("scheduler-next", "scheduler-next", "balance-next")
	attachBalanceMember(t, store, preferred, 1)
	attachBalanceMember(t, store, fallback, 2)
	_ = prepareStickyBalanceTestSplit(t, store, west, middle)
	job := readStickyBalanceTestJob(t, store)
	old := acquireBalanceRole(t, store, preferred, preferred)
	if err := store.Detach(ctx, memberIdentity(preferred)); err != nil {
		t.Fatal(err)
	}
	next := acquireBalanceRole(t, store, fallback, preferred)
	if _, err := store.ContinueStickyBalance(ctx, old, job, 0, true); !errors.Is(err, ErrFenced) {
		t.Fatalf("previous scheduler completed current job: %v", err)
	}
	if _, err := store.ContinueStickyBalance(ctx, next, job, 0, true); err != nil {
		t.Fatalf("current scheduler could not resume prior job: %v", err)
	}
}

func TestStickyBalanceStandbyPublicationInvalidatesObsoleteDrain(t *testing.T) {
	ctx := context.Background()
	for _, split := range []bool{true, false} {
		name := "merge"
		if split {
			name = "split"
		}
		t.Run(name, func(t *testing.T) {
			kv := &scopedBalanceTestKV{newBalanceTestKV()}
			west := testMember("one", "west", "balance-west")
			east := testMember("two", "east", "balance-east")
			middle := testMember("three", "middle", "balance-middle")
			spare := testMember("reserve", "east", "balance-spare")
			standbys := []mesh.Standby{{Node: spare.Node, Cell: spare.Cell}}
			store, err := OpenStickyBalanceTopology(ctx, kv, "balance-with-standby", stickyBoundaryShape(), standbys)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.EnsureWorkIndex(ctx); err != nil {
				t.Fatal(err)
			}
			for i, member := range []mesh.Member{west, east, spare} {
				attachBalanceMember(t, store, member, int64(i+1))
			}
			admitStickyResizeMember(t, store, middle)
			anchored := createAt(t, store, memberIdentity(east), 12)
			if split {
				prepareStickyBalanceTestSplit(t, store, west, middle)
			} else {
				if _, err := store.ApplyStickyGeometry(ctx, stickyResizeSplit()); err != nil {
					t.Fatal(err)
				}
				before, err := store.TopologyState(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := store.StartStickyBalance(ctx, nil, stickyResizeMerge(), middle.Cell, west.Cell,
					before.Revision, []mesh.Member{west, middle}); err != nil {
					t.Fatal(err)
				}
			}
			job := readStickyBalanceTestJob(t, store)
			before, err := store.TopologyState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Detach(ctx, memberIdentity(east)); err != nil {
				t.Fatal(err)
			}
			failover := mesh.TopologyPlan{ID: "automatic-standby-with-balance", ExpectedVersion: before.Topology.Version,
				Assignments: slices.Clone(before.Topology.Assignments)}
			for i, assignment := range failover.Assignments {
				if assignment.Node == east.Node {
					failover.Assignments[i].Node = spare.Node
				}
			}
			current, err := store.ApplyFailover(ctx, failover, east.Node, memberIdentity(spare))
			if err != nil || current.Version != job.TopologyVersion+1 || current.GeometryVersion != before.Topology.GeometryVersion {
				t.Fatalf("standby did not publish routing while balance was pending: %+v %v", current, err)
			}
			if row := storedRecord(t, store, anchored.Authority.Entity); row.Authority.Node != spare.Node ||
				row.Authority.Epoch != anchored.Authority.Epoch+1 || row.Fencing == anchored.Fencing {
				t.Fatalf("standby publication did not preserve single writer: %+v", row)
			}
			slot := store.stickyOffloadKey()
			// Model a currently reserved independent offload. No job
			// invalidation should release this singleton reservation.
			if ok, err := kv.Transact(ctx, []authoritykv.Check{{Key: slot}}, []authoritykv.Write{{Key: slot, Data: []byte("test-slot")}}); err != nil || !ok {
				t.Fatalf("install reservation: %t %v", ok, err)
			}
			if _, err := store.ContinueStickyBalance(ctx, nil, job, 0, true); !errors.Is(err, ErrFrozen) {
				t.Fatalf("invalidation overtook reserved offload: %v", err)
			}
			observedSlot, _, err := kv.Get(ctx, slot)
			if err != nil || observedSlot.Revision <= 0 {
				t.Fatalf("reserved offload disappeared: %+v %v", observedSlot, err)
			}
			if ok, err := kv.Transact(ctx, []authoritykv.Check{{Key: slot, Revision: observedSlot.Revision}}, []authoritykv.Write{{Key: slot, Delete: true}}); err != nil || !ok {
				t.Fatalf("clear reservation: %t %v", ok, err)
			}
			if got, err := store.ContinueStickyBalance(ctx, nil, job, 0, true); err != nil || got.Version != current.Version {
				t.Fatalf("invalidated job rewrote the newer topology or could not release: %+v %v", got, err)
			}
			if _, found, err := store.StickyBalance(ctx); err != nil || found {
				t.Fatalf("obsolete job remains: %t %v", found, err)
			}
			if _, found, err := kv.Get(ctx, store.topologyReceiptKey(job.Plan.ID)); err != nil || found != split {
				t.Fatalf("invalidation altered original publication history: %t %v", found, err)
			}
			createAt(t, store, memberIdentity(middle), 8)
		})
	}
}
