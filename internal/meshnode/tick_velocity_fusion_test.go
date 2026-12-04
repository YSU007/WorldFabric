package meshnode

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
)

func TestFusedTickRetainsQueueOrderAndProjectionOwnership(t *testing.T) {
	for _, lost := range []bool{false, true} {
		name := "confirmed"
		if lost {
			name = "cancel-and-lost-ack"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, backend := stampedSuccessorFixture(t)
			enableVelocityCohortFixture(t, n)
			n.config.StickyMotionFuseColdVelocity = true
			defer n.tickVelocity.close()
			warm, cold := coldTickRecord(t, n, 1), coldTickRecord(t, n, 0)
			for range 1024 {
				if _, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "stationary"}); err != nil {
					t.Fatal(err)
				}
			}
			parent := readStampedPublishInventory(t, n)
			if err := n.installWork(parent); err != nil {
				t.Fatal(err)
			}
			if _, err := n.store.RaiseEntityIDFloor(ctx, 8192); err != nil {
				t.Fatal(err)
			}
			active, cancelActive := context.WithCancel(ctx)
			defer cancelActive()
			warmRequest := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(warm.Authority.Entity, "first-warm"))
			coldRequest := queueTickVelocity(t, n.tickVelocity, active, queuedTickVelocityInput(cold.Authority.Entity, "first-cold"))
			duplicateTarget := queueTickVelocity(t, n.tickVelocity, ctx, queuedTickVelocityInput(cold.Authority.Entity, "next-cold"))
			n.EnableLifecycleEvents()
			backend.tracking = true
			if lost {
				waited := make(chan tickVelocityReply, 1)
				go func() { waited <- n.tickVelocity.wait(coldRequest, time.Time{}) }()
				backend.loseAt = 1
				backend.after = func() {
					if len(warmRequest.done) != 0 || len(duplicateTarget.done) != 0 {
						t.Fatal("write ACK bypassed the projection or same-target queue")
					}
					cancelActive()
					reply := <-waited
					if !errors.Is(reply.err, authoritykv.ErrResultUnknown) || !errors.Is(reply.err, context.Canceled) || reply.fallback {
						t.Fatalf("in-flight canceled cold input got a retryable result: %+v", reply)
					}
					if n.tickVelocity.active[cold.Authority.Entity] != coldRequest {
						t.Fatal("cancellation freed the same entity before resolving the mixed CAS")
					}
				}
			}
			err := n.tick(ctx)
			if (err != nil) != lost || errors.Is(err, authoritykv.ErrResultUnknown) != lost || len(backend.batches) != 1 ||
				n.tickVelocity.fusedAttempted.Load() != 1 || n.tickVelocity.fusedFallback.Load() != 0 {
				t.Fatalf("unexpected fused status or number of transactions: %v writes=%d", err, len(backend.batches))
			}
			if len(n.tickVelocity.pending) != 1 || n.tickVelocity.pending[0] != duplicateTarget {
				t.Fatal("fusion reordered the next same-entity input")
			}
			if found, err := n.store.LookupReceipt(ctx, cold.Authority.Entity, duplicateTarget.input.Key); found || err != nil {
				t.Fatalf("waiting duplicate target was written in the first cohort: %t %v", found, err)
			}
			for _, request := range []*tickVelocityRequest{warmRequest, coldRequest} {
				id := request.input.Command.Target
				// The in-flight cancellation consumed its own waiting result.
				reply := <-request.done
				row := readTickMover(t, n, id)
				if reply.fallback || errors.Is(reply.err, authoritykv.ErrResultUnknown) != lost || (reply.err != nil) != lost ||
					row.State.Velocity.X != 2 || (n.known[id].revision >= row.Revision) == lost {
					t.Fatalf("unexpected published or durable fused state for %d: %v", id, reply.err)
				}
				inspection, err := n.store.InspectOperations(ctx, id, []string{request.input.Key.ID})
				if err != nil || len(inspection.Receipts) != 1 || !inspection.Receipts[0].Found {
					t.Fatalf("original receipt unavailable after mixed write: %+v %v", inspection, err)
				}
				receipt := inspection.Receipts[0]
				events := n.lifecycleJournal().Read(runtimeevents.Cursor{}, runtimeevents.MaxPage,
					runtimeevents.Filter{Type: runtimeevents.CommandCommitted, Entity: id})
				if lost {
					if len(events.Events) != 0 {
						t.Fatalf("lost fused acknowledgement published a confirmed event: %+v", events.Events)
					}
				} else if len(events.Events) != 1 || events.Events[0].Revision != receipt.Revision ||
					events.Events[0].Version != receipt.Version || events.Events[0].OperationID != receipt.ID ||
					receipt.Revision != backend.batches[0].revision {
					t.Fatalf("fused event does not match its receipt and transaction: %+v %+v", events.Events, receipt)
				}
			}
			if lost {
				if n.tickVelocity.fusedUnknown.Load() != 1 || n.tickVelocity.fusedCommitted.Load() != 0 {
					t.Fatal("unknown ACK was counted as completion")
				}
			} else if n.tickVelocity.fusedCommitted.Load() != 1 || n.load.workTickSample.stampedScopeAcknowledgedRows.Load() != 1 {
				t.Fatal("combined cold start lost its known dirty projection slot")
			}
		})
	}
}
