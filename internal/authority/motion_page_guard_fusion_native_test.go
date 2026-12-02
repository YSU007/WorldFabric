package authority

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestNativeGuardedColdFusionUsesOneWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three native etcd voters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	voters := startNativeColdGuardVoters(t, ctx)
	var splitBytes int
	for _, mode := range []string{"split", "fused", "lost-ack", "old-receipt", "stale-page", "stale-at-write", "invalid-warm"} {
		t.Run(mode, func(t *testing.T) {
			trace := &nativeColdGuardTrace{RoundTripper: http.DefaultTransport}
			kv, err := authoritykv.NewEtcd(voters, &http.Client{Transport: trace})
			if err != nil {
				t.Fatal(err)
			}
			store, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, "fused-motion-"+mode, stickyBoundaryShape(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.EnableExtendedTickVelocityLimit(); err != nil {
				t.Fatal(err)
			}
			index, err := store.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			index.EnableRosterWriteAcknowledgements()
			member := testMember("one", "west", "fused-motion-native")
			if err := store.Attach(ctx, member); err != nil {
				t.Fatal(err)
			}
			actor := memberIdentity(member)
			cold, start := createColdVelocityUnit(t, store, actor)
			warm, input := createColdVelocityUnit(t, store, actor)
			if _, replay, err := store.CommitGuardedLocalVelocity(ctx, actor, "west", input.Key, input.Command, input.Condition); replay || err != nil {
				t.Fatalf("seed warm input: %t %v", replay, err)
			}
			input.Key = commandKey("warm-update", "velocity")
			input.Command.Vector.X = 1
			stop := createCompactGuardStopRow(t, store, actor)
			if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
				t.Fatal(err)
			}
			plain := createMover(t, store, actor, 2)
			// Materialize the hot overlay on the same page before sampling.
			initial, p, w := rosterAckSample(t, index, actor)
			now := time.Now()
			if _, applied, err := w.TryCommitPageGuarded(ctx, initial.Records[1:2], now, 10*time.Millisecond, nil); !applied || err != nil {
				t.Fatalf("seed physical page: %t %v", applied, err)
			}
			p.PublishRosterAcknowledgements(w)
			work, proof, writer := rosterAckSample(t, index, actor)
			inputKey := store.receiptKey(warm.Authority.Entity, input.Key.ID)
			coldKey := store.receiptKey(cold.Authority.Entity, start.Key.ID)
			if mode == "old-receipt" {
				entry, err := store.completeVelocityReceipt(authoritykv.Write{Key: coldKey}, start.Key, cold, &start.Command)
				if err != nil {
					t.Fatal(err)
				}
				if applied, err := kv.Transact(ctx, []authoritykv.Check{{Key: coldKey}}, []authoritykv.Write{entry}); !applied || err != nil {
					t.Fatalf("seed cold receipt: %t %v", applied, err)
				}
			}
			advancePage := func() {
				// Independent client changes the page without sharing or altering the monitored transaction.
				external, err := authoritykv.NewEtcd(voters, http.DefaultClient)
				if err != nil {
					t.Fatal(err)
				}
				page := store.motionPages.pageKey(actor.Node, warm.Authority.Entity)
				row, found, err := external.Get(ctx, page)
				if !found || err != nil {
					t.Fatalf("read shared motion page: %t %v", found, err)
				}
				if applied, err := external.Transact(ctx, []authoritykv.Check{{Key: page, Revision: row.Revision}},
					[]authoritykv.Write{{Key: page, Data: row.Data}}); !applied || err != nil {
					t.Fatalf("advance shared page: %t %v", applied, err)
				}
			}
			if mode == "stale-page" {
				advancePage()
			} else if mode == "stale-at-write" {
				trace.beforeWrite = advancePage
			} else if mode == "invalid-warm" {
				input.Command.Vector = foundation.Vec2{}
			}
			trace.monitor(coldKey, mode == "lost-ack")
			warmInputs, coldInputs := []MotionVelocityInput{input}, []MotionVelocityInput{start}
			var moved, started []Record
			var applied bool
			if mode == "split" {
				moved, applied, err = writer.TryCommitPageGuardedInputs(ctx, work.Records[1:], warmInputs, now, time.Second, nil)
				if !applied || err != nil {
					t.Fatalf("separate movement: %t %v", applied, err)
				}
				started, applied, err = proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, "west", writer.TopologyRevision(), coldInputs)
			} else {
				moved, started, applied, err = writer.TryCommitPageGuardedWithCold(ctx, work.Records[1:], warmInputs, coldInputs, now, time.Second, nil)
			}
			reads, writes, encoded := trace.readRequests, trace.writeRequests, trace.writeBytes
			wantReads := 1
			if mode == "invalid-warm" {
				wantReads = 0
			}
			if reads != wantReads {
				t.Fatalf("expected %d cold snapshot RPC; got %d", wantReads, reads)
			}
			switch mode {
			case "old-receipt", "stale-page", "stale-at-write", "invalid-warm":
				wantWrites := 0
				if mode == "stale-at-write" {
					wantWrites = 1 // An etcd compare rejection proves there was no commit.
				}
				if applied || err != nil || len(moved)+len(started) != 0 || writes != wantWrites {
					t.Fatalf("stale proof unexpectedly wrote: %t %v reads=%d writes=%d", applied, err, reads, writes)
				}
				if _, found, err := kv.Get(ctx, inputKey); found || err != nil {
					t.Fatalf("stale fusion created a warm receipt: %t %v", found, err)
				}
				if mode != "old-receipt" {
					if _, found, err := kv.Get(ctx, coldKey); found || err != nil {
						t.Fatalf("stale fusion created a cold receipt: %t %v", found, err)
					}
				}
				return
			case "lost-ack":
				if applied || !errors.Is(err, authoritykv.ErrResultUnknown) || len(moved)+len(started) != 0 || writes != 1 || trace.revision <= 0 {
					t.Fatalf("ambiguous transaction was confirmed or retried: %t %v reads=%d writes=%d", applied, err, reads, writes)
				}
				before := index.cached.Load()
				proof.PublishRosterAcknowledgements(writer)
				if index.cached.Load() != before {
					t.Fatal("ambiguous fusion advanced the work cache")
				}
				for _, endpoint := range voters {
					readNativeColdReceipt(t, ctx, endpoint, coldKey, trace.revision)
					readNativeColdReceipt(t, ctx, endpoint, inputKey, trace.revision)
				}
				return
			case "split":
				splitBytes = encoded
				if writes != 2 {
					t.Fatalf("separate path made %d writes", writes)
				}
			case "fused":
				if writes != 1 || encoded >= splitBytes {
					t.Fatalf("fusion wrote %d RPCs and %d bytes, baseline %d bytes", writes, encoded, splitBytes)
				}
			}
			if !applied || err != nil || len(started) != 1 || len(moved) != 3 ||
				started[0].State.Position != cold.State.Position || started[0].State.ViewVersion != cold.State.ViewVersion ||
				started[0].State.Version != cold.State.Version+1 || started[0].State.Velocity != start.Command.Vector ||
				moved[0].State.Position.X != work.Records[1].State.Position.X+1 || moved[0].State.Velocity != input.Command.Vector ||
				moved[1].Authority != stop.Authority || moved[1].State.Velocity != (foundation.Vec2{}) ||
				moved[2].State.Position.X != plain.State.Position.X+1 || (mode == "fused" && moved[0].Revision != started[0].Revision) {
				t.Fatalf("incorrect warm/cold/stop state: moved=%d starts=%d applied=%t err=%v", len(moved), len(started), applied, err)
			}
			t.Logf("%s %d read RPC, %d durable write RPC, %d write payload bytes", mode, reads, writes, encoded)
			proof.PublishRosterAcknowledgements(writer)
			next, _, _ := readRosterCache(t, index, actor)
			if next.Records[0].Revision != started[0].Revision || next.Records[0].State.Velocity != start.Command.Vector ||
				next.Records[1].State.Position != moved[0].State.Position || next.Records[3].State.Position != moved[2].State.Position {
				t.Fatal("the next snapshot did not retain every effective position and cold start")
			}
			for _, endpoint := range voters {
				readNativeColdReceipt(t, ctx, endpoint, coldKey, started[0].Revision)
				readNativeColdReceipt(t, ctx, endpoint, inputKey, moved[0].Revision)
			}
		})
	}
}
