package meshnode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

type recordedVelocityCohort struct {
	checks   []authoritykv.Check
	writes   []authoritykv.Write
	revision int64
	cluster  uint64
}

type velocityCohortKV struct {
	prelockStore
	tracking bool
	loseAt   int
	after    func()
	batches  []recordedVelocityCohort
}

func enableVelocityCohortFixture(t *testing.T, n *Node) {
	t.Helper()
	n.config.StickyMotionMarkerDelta = true
	n.config.StickyMotionLargePageGuardBatch = true
	n.config.StickyMotionSampledPageGuardBudget = true
	n.config.StickyMotionGuardedStopBatch = true
	n.config.StickyMotionScalarColdInventory = true
	n.config.StickyMotionAckRosterStamp = true
	n.config.StickyMotionGuardReuseRebase = true
	n.config.StickyMotionColdGuardRebase = true
	n.config.StickyMotionColdVelocityBatch = true
	n.config.StickyMotionTickVelocity = true
	n.config.StickyMotionTickVelocityLimit = mesh.ExtendedWideTickVelocityLimit
	n.config.StickyMotionTickVelocityCohorts = true
	n.tickVelocity = newTickVelocityQueue(n.config.TickVelocityAdmissionLimit())
	if err := n.store.EnableExtendedTickVelocityLimit(); err != nil {
		t.Fatal(err)
	}
	n.workIndex.EnableRosterWriteAcknowledgements()
}

func (kv *velocityCohortKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	return kv.transact(ctx, 0, checks, writes)
}

func (kv *velocityCohortKV) TransactRevisionForCluster(ctx context.Context, cluster uint64, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if cluster != 1 {
		return false, 0, authoritykv.ErrClusterChanged
	}
	return kv.transact(ctx, cluster, checks, writes)
}

func (kv *velocityCohortKV) transact(ctx context.Context, cluster uint64, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	applied, revision, err := kv.prelockStore.TransactRevision(ctx, checks, writes)
	if !kv.tracking {
		return applied, revision, err
	}
	kv.batches = append(kv.batches, recordedVelocityCohort{
		checks: slices.Clone(checks), writes: slices.Clone(writes), revision: revision, cluster: cluster,
	})
	if kv.after != nil {
		kv.after()
	}
	if applied && err == nil && len(kv.batches) == kv.loseAt {
		return false, 0, authoritykv.ErrResultUnknown
	}
	return applied, revision, err
}

func TestVelocityCohortsFenceHotAndColdReceipts(t *testing.T) {
	for _, tc := range []struct {
		name            string
		first, second   float64
		loseAt, stamped int
		fuse            bool
	}{
		{name: "hot", first: 1, second: 1},
		{name: "cold", stamped: 2},
		{name: "hot and cold", first: 1, stamped: 1},
		{name: "fusion above single-transaction limit", first: 1, stamped: 1, fuse: true},
		{name: "cold lost second ACK", stamped: 2, loseAt: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			backend := &velocityCohortKV{prelockStore: prelockMemory{authoritykv.NewMemory()}}
			n := newTickFixtureWithRoster(t, backend, true, true, true, true, true, true)
			enableVelocityCohortFixture(t, n)
			n.config.StickyMotionFuseColdVelocity = tc.fuse
			type placement struct {
				velocity float64
				request  *tickVelocityRequest
				deferred bool
			}
			var inputs []placement
			for page, count := range []int{31, 20} {
				if page > 0 {
					floor := foundation.EntityID(page * authority.WideMotionPageWidth)
					if _, err := n.store.RaiseEntityIDFloor(ctx, floor); err != nil {
						t.Fatal(err)
					}
				}
				velocity := []float64{tc.first, tc.second}[page]
				for i := range count {
					row := coldTickRecord(t, n, velocity)
					request := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(row.Authority.Entity, "cohort-input"))
					inputs = append(inputs, placement{velocity: velocity, request: request, deferred: i >= mesh.ExtendedWideTickVelocityLimit})
				}
			}
			// Establish the current marker baseline before any guarded writes.
			if _, _, _, err := n.workIndex.ListForCompactMotionWorkerTick(ctx, n.member, true); err != nil {
				t.Fatal(err)
			}
			backend.tracking, backend.loseAt = true, tc.loseAt
			backend.after = func() {
				for _, input := range inputs {
					if len(input.request.done) != 0 {
						t.Fatal("receipt was returned before the Tick published")
					}
				}
			}
			err := n.tick(ctx)
			if (err != nil) != (tc.loseAt != 0) || errors.Is(err, authoritykv.ErrResultUnknown) != (tc.loseAt != 0) ||
				len(backend.batches) != 2 || len(n.tickVelocity.pending) != 3 {
				t.Fatalf("cohorts did not partition a Tick: batches=%d pending=%d err=%v", len(backend.batches), len(n.tickVelocity.pending), err)
			}
			if tc.fuse && (n.tickVelocity.fusedAttempted.Load() != 1 || n.tickVelocity.fusedFallback.Load() != 1 || n.tickVelocity.fusedCommitted.Load() != 0) {
				t.Fatal("single-transaction limit bypassed or rejected the original two cohorts")
			}
			committed, ticks := uint64(mesh.CohortTickVelocityLimit), uint64(1)
			if tc.loseAt != 0 {
				committed, ticks = mesh.ExtendedWideTickVelocityLimit, 0
			}
			if n.tickVelocity.applied.Load() != committed || n.tickVelocity.cohortTicks.Load() != ticks ||
				n.tickVelocity.fallback.Load() != 0 || n.tickVelocity.unknown.Load() != uint64(mesh.CohortTickVelocityLimit)-committed {
				t.Fatalf("wrong acknowledgements: durable=%d extended=%d fallback=%d unknown=%d", n.tickVelocity.applied.Load(),
					n.tickVelocity.cohortTicks.Load(), n.tickVelocity.fallback.Load(), n.tickVelocity.unknown.Load())
			}
			checkVelocityCohortTransactions(t, backend.batches, tc.stamped)
			for _, input := range inputs {
				request := input.request
				id := request.input.Command.Target
				receipt, found, err := n.store.ResolveCommand(ctx, id, request.input.Key)
				if err != nil || found == input.deferred {
					t.Fatalf("unexpected receipt for %d: %+v %t %v", id, receipt, found, err)
				}
				if input.deferred {
					if len(request.done) != 0 {
						t.Fatalf("deferred same-page input %d was resolved", id)
					}
					continue
				}
				reply := n.tickVelocity.wait(request, time.Time{})
				lost := authority.WideMotionPageGroup(id) == 1 && tc.loseAt != 0
				if reply.fallback || errors.Is(reply.err, authoritykv.ErrResultUnknown) != lost ||
					!lost && (reply.err != nil || reply.owner.Entity != id) ||
					receipt.State.Velocity != request.input.Command.Vector {
					t.Fatalf("unexpected per-input recovery for %d: %+v", id, reply)
				}
				active, err := n.store.GetActive(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				expected := foundation.Version(2)
				if input.velocity != 0 {
					expected++
				}
				if active.State.Version != expected {
					t.Fatalf("input or motion of %d repeated: %+v", id, active)
				}
			}
		})
	}
}

func TestNativeVelocityCohortsPublishExactReceipts(t *testing.T) {
	store := os.Getenv("DWE_TEST_ETCD")
	if store == "" {
		t.Skip("set DWE_TEST_ETCD to isolated etcd voters")
	}
	ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	kv, err := authoritykv.NewEtcd(strings.Split(store, ","), nil)
	if err != nil {
		t.Fatal(err)
	}
	n := newTickFixtureWithRoster(t, kv, true, true, true, true, true, true)
	enableVelocityCohortFixture(t, n)
	var inputs []*tickVelocityRequest
	for i := range mesh.CohortTickVelocityLimit {
		// Spread all requests across different cohorts, so a single
		// 28-input CAS could not fit the 96-operation transaction budget.
		if _, err := n.store.RaiseEntityIDFloor(ctx, foundation.EntityID(i*authority.WideMotionPageWidth)); err != nil {
			t.Fatal(err)
		}
		row := coldTickRecord(t, n, 0)
		inputs = append(inputs, queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(row.Authority.Entity, "native-cohort")))
	}
	if _, _, _, err := n.workIndex.ListForCompactMotionWorkerTick(ctx, n.member, true); err != nil {
		t.Fatal(err)
	}
	n.EnableLifecycleEvents()
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n.tickVelocity.applied.Load() != mesh.CohortTickVelocityLimit || n.tickVelocity.cohortTicks.Load() != 1 ||
		n.tickVelocity.coldAttempts.Load() != 3 || n.tickVelocity.fallback.Load() != 0 {
		t.Fatalf("native sparse cohorts: applied=%d multi-cohort-ticks=%d attempts=%d fallbacks=%d",
			n.tickVelocity.applied.Load(), n.tickVelocity.cohortTicks.Load(), n.tickVelocity.coldAttempts.Load(), n.tickVelocity.fallback.Load())
	}
	for _, input := range inputs {
		id := input.input.Command.Target
		reply := n.tickVelocity.wait(input, time.Time{})
		receipt, found, err := n.store.ResolveCommand(ctx, id, input.input.Key)
		if reply.err != nil || reply.fallback || reply.owner.Entity != id || err != nil || !found ||
			receipt.State.Velocity != input.input.Command.Vector || receipt.State.Version != 2 {
			t.Fatalf("native receipt and acknowledgement disagree for %d: %+v %t %v", id, reply, found, err)
		}
	}
	events := n.lifecycleJournal().Read(runtimeevents.Cursor{}, runtimeevents.MaxPage, runtimeevents.Filter{Type: runtimeevents.CommandCommitted})
	if len(events.Events) != len(inputs) {
		t.Fatalf("expected one native commit per cold receipt, got %d events for %d inputs", len(events.Events), len(inputs))
	}
	byEntity := make(map[foundation.EntityID]runtimeevents.Event, len(inputs))
	revisions := map[int64]bool{}
	for _, event := range events.Events {
		if _, duplicate := byEntity[event.Entity]; duplicate {
			t.Fatalf("duplicate native cold commit for entity %d", event.Entity)
		}
		byEntity[event.Entity], revisions[event.Revision] = event, true
	}
	for offset := 0; offset < len(inputs); offset += authority.MaxInspectedOperations {
		batch := inputs[offset:min(offset+authority.MaxInspectedOperations, len(inputs))]
		selections := make([]authority.ReceiptSelection, 0, len(batch))
		for _, input := range batch {
			selections = append(selections, authority.ReceiptSelection{Entity: input.input.Command.Target, ID: input.input.Key.ID})
		}
		report, err := n.store.InspectReceipts(ctx, selections)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range report.Receipts {
			event := byEntity[row.Entity]
			if !row.Found || event.Revision != row.Revision || event.Version != row.Version ||
				event.Epoch != row.Epoch || event.OperationID != row.ID || event.Owner != row.Owner {
				t.Fatalf("native cold commit does not match the independent store receipt: %+v %+v", event, row)
			}
		}
	}
	if len(revisions) != 3 {
		t.Fatalf("expected three distinct cold transaction revisions, got %v", revisions)
	}
	t.Log("48 native cold input events correspond to 48 distinct durable receipts across three fenced revisions")
}

func TestVelocityCohortsKeepBackpressureAndSameEntityOrder(t *testing.T) {
	ctx := context.Background()
	q := newTickVelocityQueue(mesh.CohortTickVelocityLimit)
	var records []authority.Record
	var requests []*tickVelocityRequest
	for i := range tickVelocityBacklog - 1 {
		id := foundation.EntityID(i + 1)
		records = append(records, authority.Record{Authority: mesh.Authority{Entity: id}})
		requests = append(requests, queueTickVelocity(t, q, ctx, queuedTickVelocityInput(id, "first")))
	}
	follow := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(31, "second"))
	if _, err := q.enqueue(ctx, queuedTickVelocityInput(70, "overflow")); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("cohort admission lost bounded backpressure: %v", err)
	}
	warm, _, _ := q.claimForTick(records, nil, nil)
	if !slices.Equal(warm, requests[:maxTickVelocityLimit]) || q.pending[len(q.pending)-1] != follow {
		t.Fatal("same physical page exceeded its per-transaction input allowance")
	}
	for _, request := range warm {
		q.complete(request, mesh.Authority{}, nil)
	}
	warm, _, _ = q.claimForTick(records, nil, nil)
	if !slices.Equal(warm, requests[maxTickVelocityLimit:2*maxTickVelocityLimit]) || q.claimExpired(follow) {
		t.Fatal("the next physical cohort overtook a predecessor's active entity")
	}
}

func checkVelocityCohortTransactions(t *testing.T, batches []recordedVelocityCohort, wantStamped int) {
	t.Helper()
	pages := make(map[string]struct{})
	var stampRevision int64
	stamped := 0
	for i, batch := range batches {
		if len(batch.checks) > 96 || len(batch.writes) > 96 {
			t.Fatalf("division exceeded the original operation guards: %+v", batch)
		}
		var bytes, guards int
		for _, check := range batch.checks {
			bytes += len(check.Key)
			if stampRevision > 0 && strings.Contains(check.Key, "/work-roster-stamps/") && check.Revision != stampRevision {
				t.Fatal("cold cohort did not consume the immediately preceding stamp")
			}
		}
		for _, write := range batch.writes {
			bytes += len(write.Key) + len(write.Data)
			switch {
			case strings.Contains(write.Key, "/motion-base-guards/"):
				if _, found := pages[write.Key]; found {
					t.Fatal("physical guard reused by separate velocity cohorts")
				}
				pages[write.Key] = struct{}{}
				guards++
			case strings.Contains(write.Key, "/work-roster-stamps/"):
				if batch.cluster != 1 || batch.revision <= stampRevision {
					t.Fatal("cold roster publication did not use increasing revisions on its source cluster")
				}
				stampRevision, stamped = batch.revision, stamped+1
			}
		}
		if guards != 1 || bytes > 768<<10 {
			t.Fatalf("cohort %d used %d physical guards and %d bytes", i, guards, bytes)
		}
	}
	if stamped != wantStamped {
		t.Fatalf("unexpected roster stamp count: got %d, want %d", stamped, wantStamped)
	}
}

func BenchmarkVelocityCohortAdmission(b *testing.B) {
	for _, limit := range []int{mesh.ExtendedWideTickVelocityLimit, mesh.CohortTickVelocityLimit} {
		b.Run(fmt.Sprint(limit), func(b *testing.B) {
			ctx := context.Background()
			q := newTickVelocityQueue(limit)
			var candidates []authority.Record
			var requests []*tickVelocityRequest
			for i := range tickVelocityBacklog {
				id := foundation.EntityID(i/16*authority.WideMotionPageWidth + i%16 + 1)
				candidates = append(candidates, authority.Record{Authority: mesh.Authority{Entity: id}})
				request, err := q.enqueue(ctx, queuedTickVelocityInput(id, "bench"))
				if err != nil {
					b.Fatal(err)
				}
				requests = append(requests, request)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				q.pending = append(q.pending[:0], requests...)
				clear(q.active)
				moving, _, _ := q.claimForTick(candidates, nil, nil)
				if len(moving) != limit {
					b.Fatalf("admitted %d requests", len(moving))
				}
			}
		})
	}
}
