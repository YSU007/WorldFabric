package authority

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestNativeColdVelocityStopProofThreeVoters(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three native etcd voters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	endpoints := startNativeColdGuardVoters(t, ctx)
	for _, mode := range []string{"confirmed", "page", "marker", "member", "topology", "external-start", "existing-receipt", "mixed", "lost-ack"} {
		t.Run(mode, func(t *testing.T) {
			trace := &nativeColdGuardTrace{RoundTripper: http.DefaultTransport}
			kv, err := authoritykv.NewEtcd(endpoints, &http.Client{Transport: trace})
			if err != nil {
				t.Fatal(err)
			}
			store, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, "cold-stop-proof-"+mode, stickyBoundaryShape(), nil)
			if err != nil {
				t.Fatal(err)
			}
			index, err := store.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			index.EnableRosterWriteAcknowledgements()
			index.EnableColdVelocityStopProof()
			member := testMember("one", "west", "native-cold-stop")
			if err := store.Attach(ctx, member); err != nil {
				t.Fatal(err)
			}
			actor := memberIdentity(member)
			stopped := createCompactGuardStopRow(t, store, actor)
			createMover(t, store, actor, 2)
			if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
				t.Fatal(err)
			}
			createMover(t, store, actor, 2)
			id := stopped.Authority.Entity
			input := MotionVelocityInput{
				Key:       commandKey("start", "velocity"),
				Command:   entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}},
				Condition: entity.PublicUintCondition{Kind: "mover", Key: "health", NonZero: true},
			}
			receipt := store.receiptKey(id, input.Key.ID)
			var mixed MotionVelocityInput
			if mode == "mixed" {
				_, mixed = createColdVelocityUnit(t, store, actor)
			}
			work, initial, writer := rosterAckSample(t, index, actor)
			now := time.Now()
			original, ok, err := writer.TryCommitPageGuarded(ctx, work.Records[:3], now, time.Second, nil)
			if !ok || err != nil || len(original) != 3 || original[0].State.Velocity != (foundation.Vec2{}) {
				t.Fatalf("guarded Stop: applied=%t rows=%d err=%v", ok, len(original), err)
			}
			initial.PublishRosterAcknowledgements(writer)
			stopped = original[0]

			work, proof, stats := readRosterCache(t, index, actor)
			if stats.CompactGuardReuseStoppedRows != 1 || proof.rosterAck == nil {
				t.Fatalf("Stop was not recognized in the next identified sample: %+v", stats)
			}
			_, writer, err = proof.Topology(ctx, true)
			if err != nil || writer.coldStops == nil {
				t.Fatalf("Stop proof did not reach writer: %v", err)
			}
			page := store.motionPages.pageKey(actor.Node, id)
			hot, ok, err := writer.TryCommitPageGuarded(ctx, work.Records[1:3], now.Add(time.Second), time.Second, nil)
			if !ok || err != nil || len(hot) != 2 || writer.compactTail.check.Key == page ||
				writer.coldStops.pages[page].page.Revision != hot[0].Revision {
				t.Fatalf("non-tail page was not advanced by the identified hot CAS: applied=%t rows=%d err=%v", ok, len(hot), err)
			}
			replace := func(key string) {
				t.Helper()
				row, found, err := kv.Get(ctx, key)
				if err != nil || !found {
					t.Fatalf("get %s: found=%t %v", key, found, err)
				}
				ok, err := kv.Transact(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}},
					[]authoritykv.Write{{Key: key, Data: row.Data, LeaseID: row.LeaseID}})
				if err != nil || !ok {
					t.Fatalf("replace %s: applied=%t %v", key, ok, err)
				}
			}
			switch mode {
			case "page":
				replace(page)
			case "marker":
				replace(store.workKey(actor.Node, id))
			case "member":
				if err := store.Detach(ctx, actor); err != nil {
					t.Fatal(err)
				}
				newMember := testMember("one", "west", "native-cold-replacement")
				if err := store.Attach(ctx, newMember); err != nil {
					t.Fatal(err)
				}
			case "topology":
				replace(store.topologyKey())
			case "external-start":
				external := input.Command
				external.Vector.X = 3
				if row, replay, err := store.CommitGuardedLocalVelocity(ctx, actor, "west",
					commandKey("external", "other-velocity"), external, input.Condition); replay || err != nil || row.State.Velocity != external.Vector {
					t.Fatalf("external velocity: replay=%t err=%v row=%+v", replay, err, row)
				}
			case "existing-receipt":
				// Seed just the receipt to isolate the absence compare from all
				// state, marker and guard comparisons.
				seed, err := store.completeVelocityReceipt(authoritykv.Write{Key: receipt}, input.Key, stopped, &input.Command)
				if err != nil {
					t.Fatal(err)
				}
				ok, revision, err := kv.TransactRevision(ctx, []authoritykv.Check{{Key: receipt}}, []authoritykv.Write{seed})
				if !ok || err != nil {
					t.Fatalf("seed prior receipt: applied=%t err=%v", ok, err)
				}
				t.Cleanup(func() {
					for _, endpoint := range endpoints {
						readNativeColdReceipt(t, ctx, endpoint, receipt, revision)
					}
				})
			}

			trace.bases = [][]byte{nativeColdGuardKey(store.motionPages.physicalRecordKey(store.recordKey(id)))}
			trace.monitor(receipt, mode == "lost-ack")
			inputs := []MotionVelocityInput{input}
			if mode == "mixed" {
				inputs = append(inputs, mixed)
			}
			updated, applied, err := proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, "west", writer.TopologyRevision(), inputs)
			counts := index.RosterAckMetrics()
			wantReads, wantWrites := 1, 1
			switch mode {
			case "confirmed", "lost-ack":
				wantReads = 0
			case "page", "marker":
				wantWrites = 2 // One known compare rejection, then a fresh read and CAS.
			}
			if trace.baseReads != wantReads || trace.attempts != wantWrites {
				t.Fatalf("cold read/write requests = %d/%d, want %d/%d, metrics=%v err=%v",
					trace.baseReads, trace.attempts, wantReads, wantWrites, counts, err)
			}
			if wantReads == 0 && trace.readRequests != 0 {
				t.Fatalf("proved cold write made %d read RPCs", trace.readRequests)
			}
			var revision int64
			switch mode {
			case "lost-ack":
				if applied || !errors.Is(err, authoritykv.ErrResultUnknown) || len(updated) != 0 || trace.revision <= hot[0].Revision ||
					counts["cold_stop_fallback"] != 0 || counts["cold_stop_confirmed"] != 0 {
					t.Fatalf("unknown cold ACK was retried or confirmed: rows=%d applied=%t metrics=%v err=%v", len(updated), applied, counts, err)
				}
				revision = trace.revision
				before := index.cached.Load()
				proof.PublishRosterAcknowledgements(writer)
				if index.cached.Load() != before {
					t.Fatal("unknown cold ACK advanced the work cache")
				}
			case "member", "topology", "external-start", "existing-receipt":
				var wantErr error
				if mode == "topology" {
					// The fixed topology is pinned to the placement marker.
					wantErr = ErrPlacementMode
				}
				if applied || !errors.Is(err, wantErr) || len(updated) != 0 || counts["cold_stop_fallback"] != 1 || counts["cold_stop_confirmed"] != 0 {
					t.Fatalf("stale control or base allowed a cold write: rows=%d applied=%t metrics=%v err=%v", len(updated), applied, counts, err)
				}
				if _, found, err := kv.Get(ctx, receipt); found != (mode == "existing-receipt") || err != nil {
					t.Fatalf("unexpected durable receipt: found=%t err=%v", found, err)
				}
				t.Logf("%s rejected old fence, followed by one fresh read", mode)
				return
			default:
				if !applied || err != nil || len(updated) != len(inputs) || updated[0].Revision <= hot[0].Revision {
					t.Fatalf("cold CAS failed: rows=%d applied=%t err=%v", len(updated), applied, err)
				}
				revision = updated[0].Revision
				if (counts["cold_stop_confirmed"] == 1) != (mode == "confirmed") ||
					(counts["cold_stop_eligible"] == 0) != (mode == "mixed") {
					t.Fatalf("unexpected success classification: %v", counts)
				}
			}
			resolved, found, err := store.ResolveCommand(ctx, id, input.Key)
			if err != nil || !found || resolved.Revision != revision || resolved.State.Position != stopped.State.Position ||
				resolved.State.Version != stopped.State.Version+1 || resolved.State.ViewVersion != stopped.State.ViewVersion ||
				resolved.Authority != stopped.Authority || resolved.State.Velocity != input.Command.Vector {
				t.Fatalf("cold input moved during its write or lost its durable receipt: %+v found=%t err=%v", resolved, found, err)
			}
			for _, endpoint := range endpoints {
				readNativeColdReceipt(t, ctx, endpoint, receipt, revision)
			}
			if _, replay, err := store.CommitGuardedLocalVelocity(ctx, actor, "west", input.Key, input.Command, input.Condition); !replay || err != nil ||
				trace.attempts != wantWrites {
				t.Fatalf("receipt replay wrote or failed: replay=%t writes=%d err=%v", replay, trace.attempts, err)
			}
			if mode == "confirmed" {
				proof.PublishRosterAcknowledgements(writer)
				work, _, _ := readRosterCache(t, index, actor)
				next := work.Records[slices.Index(work.Indexed, id)]
				if next.Revision != revision || next.State.Version != resolved.State.Version || next.State.Velocity != input.Command.Vector {
					t.Fatal("confirmed cold write did not advance the next work sample")
				}
			}
			t.Logf("%s used %d reads and %d write requests, with one receipt version on every voter", mode, wantReads, wantWrites)
		})
	}
}
