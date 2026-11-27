package meshnode

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type prepareTestBackend interface {
	authoritykv.ScopedStore
	authoritykv.RevisionStore
}

type prepareTestKV struct {
	prepareTestBackend
	pointReads   atomic.Int32
	exactReads   atomic.Int32
	casAttempts  atomic.Int32
	prepareCount atomic.Int32
	loseAck      atomic.Bool
	lostRows     []authority.Record
}

func (k *prepareTestKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	k.pointReads.Add(1)
	return k.prepareTestBackend.Get(ctx, key)
}

func (k *prepareTestKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	k.exactReads.Add(1)
	return k.prepareTestBackend.GetMany(ctx, keys)
}

func (k *prepareTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	k.casAttempts.Add(1)
	ok, revision, err := k.prepareTestBackend.TransactRevision(ctx, checks, writes)
	for _, write := range writes {
		if !strings.HasSuffix(write.Key, "/migration-barrier") {
			continue
		}
		k.prepareCount.Add(1)
		if !ok || err != nil || !k.loseAck.CompareAndSwap(true, false) {
			break
		}
		for _, write := range writes {
			if !strings.Contains(write.Key, "/records/") {
				continue
			}
			var record authority.Record
			if err := json.Unmarshal(write.Data, &record); err == nil {
				k.lostRows = append(k.lostRows, record)
			}
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func TestTickHandoffPreparationUsesOneReadAndOneCAS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &prepareTestKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture := newControlledHandoff(t, ctx, kv, 1, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	indices := make([]int, len(fixture.before))
	for i := range indices {
		indices[i] = i
	}
	for _, i := range []int{1, 3} {
		before := fixture.before[i]
		state := before.State
		if err := state.ApplyKinematics(entity.Command{Kind: entity.SetVelocity, Target: state.ID}); err != nil {
			t.Fatal(err)
		}
		if _, err := source.store.Commit(ctx, source.identity(), before, authority.Update{State: state}); err != nil {
			t.Fatal(err)
		}
	}

	kv.pointReads.Store(0)
	kv.exactReads.Store(0)
	kv.casAttempts.Store(0)
	prepared, err := source.beginTickHandoffBatch(ctx, fixture.before, tickHandoffTask{cell: target.member.Cell, indices: indices}, time.Now())
	if err != nil || prepared.target != target.member || len(prepared.indices) != handoffCohortWidth-2 ||
		len(prepared.skipped) != 2 || prepared.skipped[0] != 1 || prepared.skipped[1] != 3 {
		t.Fatalf("begin selected an invalid cohort: %+v, %v", prepared, err)
	}
	if reads, point, writes := kv.exactReads.Load(), kv.pointReads.Load(), kv.casAttempts.Load(); reads != 1 || point != 0 || writes != 1 {
		t.Fatalf("backend calls = %d exact reads, %d point reads, %d CAS", reads, point, writes)
	}
	for i, notice := range prepared.notice.Moves {
		at := prepared.indices[i]
		record, err := source.store.Get(ctx, notice.Entity)
		if err != nil || notice.Entity != fixture.ids[at] || notice.MigrationID == "" || record.Migration == nil ||
			record.Migration.ID != notice.MigrationID || record.Migration.Stage != authority.Transferring {
			t.Fatalf("notice %d diverged from its prepared entity: %+v, %+v, %v", i, notice, record, err)
		}
	}
	before := kv.casAttempts.Load()
	if err := source.executeHandoffBatch(ctx, fixture.before, prepared); err != nil {
		t.Fatal(err)
	}
	// The only remaining writes are Ready and the authority commit.
	if after := kv.casAttempts.Load() - before; after != 2 {
		t.Fatalf("transfer after a confirmed preparation used %d writes, want Ready and Commit", after)
	}
	for _, index := range prepared.indices {
		if !target.owns(fixture.before[index]) || fixture.before[index].Migration.Stage != authority.Committed {
			t.Fatalf("target did not commit the expected authority: %+v", fixture.before[index])
		}
	}
}

func TestTickHandoffPreparationLostACKReconcilesOriginalIDs(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		verifyLostPreparationACK(t, authoritykv.NewMemory(), handoffCohortWidth)
	})
	t.Run("singleton", func(t *testing.T) {
		verifyLostPreparationACK(t, authoritykv.NewMemory(), 1)
	})
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyLostPreparationACK(t, backend, handoffCohortWidth)
		})
	}
}

func verifyLostPreparationACK(t *testing.T, backend prepareTestBackend, cohort int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kv := &prepareTestKV{prepareTestBackend: backend}
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, true, cohort)
	source, target := fixture.nodes[0], fixture.nodes[1]
	kv.loseAck.Store(true)
	if err := fixture.tick(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if kv.loseAck.Load() || len(kv.lostRows) != cohort || kv.prepareCount.Load() != 1 ||
		source.load.handoffBatchRecoveries.Load() != 1 {
		t.Fatalf("prepare was not reconciled exactly once: lost rows=%d, prepare attempts=%d, recoveries=%d",
			len(kv.lostRows), kv.prepareCount.Load(), source.load.handoffBatchRecoveries.Load())
	}
	for _, prepared := range kv.lostRows {
		if prepared.Migration == nil || prepared.Migration.Stage != authority.Transferring {
			t.Fatalf("accepted CAS did not seal the intended transfer: %+v", prepared.Migration)
		}
		record, err := source.store.Get(ctx, prepared.Authority.Entity)
		if err != nil || !target.owns(record) || record.Authority.Epoch != prepared.Authority.Epoch+1 ||
			record.Fencing == prepared.Fencing || record.State.Position != (foundation.Vec2{X: 1, Y: prepared.State.Position.Y}) ||
			record.State.Version != prepared.State.Version+1 || record.Migration == nil || record.Migration.ID != prepared.Migration.ID {
			t.Fatalf("entity %d resubmitted its uncertain movement: %+v, %v", prepared.Authority.Entity, record, err)
		}
	}
}

type scalarHandoffPeer struct {
	http.RoundTripper
	paths []string
}

func (p *scalarHandoffPeer) RoundTrip(request *http.Request) (*http.Response, error) {
	p.paths = append(p.paths, request.URL.Path)
	switch request.URL.Path {
	case readyBatchPath, activateBatchPath:
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	default:
		return p.RoundTripper.RoundTrip(request)
	}
}

func TestTickSingletonHandoffCanReconcileWithLegacyPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	transport := &scalarHandoffPeer{RoundTripper: source.http.Transport}
	client := *source.http
	client.Transport = transport
	source.http = &client
	if err := fixture.tick(ctx, 0); err != nil {
		t.Fatal(err)
	}
	before := fixture.before[0]
	after, err := source.store.Get(ctx, before.Authority.Entity)
	if err != nil || !target.owns(after) || after.Authority.Epoch != before.Authority.Epoch+1 ||
		after.State.Position.X != 1 || after.State.Version != before.State.Version+1 || after.Migration == nil ||
		after.Migration.Stage != authority.Forwarding {
		t.Fatalf("legacy peer did not complete the original move: %+v, %v", after, err)
	}
	if !slices.Equal(transport.paths, []string{readyBatchPath, "/internal/v2/ready", "/internal/v2/activate"}) ||
		source.load.handoffBatchRecoveries.Load() != 1 || source.load.handoffFailures.Load() != 0 ||
		len(source.localReplicas(fixture.bounds[0])) != 0 || len(target.localReplicas(fixture.bounds[1])) != 1 {
		t.Fatalf("unexpected legacy recovery via %v", transport.paths)
	}
	fixture.prune(t, ctx, fixture.prefix+"migrations/", 1)
}

func TestTickHandoffSingletonLeavesBusinessMovesOnScalarProtocol(t *testing.T) {
	for _, kind := range []string{"due_timer", "command"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
			source, target := fixture.nodes[0], fixture.nodes[1]
			before := fixture.before[0]
			command := entity.Command{
				Kind: entity.Move, Target: before.Authority.Entity, Vector: foundation.Vec2{X: .5},
			}
			const id = "business-move"
			var receiptPrefix string
			if kind == "due_timer" {
				receiptPrefix = "fire:"
				_, err := source.store.Commit(ctx, source.identity(), before, authority.Update{
					State: before.State, Timers: []authority.Timer{{ID: id, At: time.Unix(1, 0), Command: command}},
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := fixture.tick(ctx, 0); err != nil {
					t.Fatal(err)
				}
			} else {
				receiptPrefix = "command:"
				request := mesh.CommandRequest{ID: id, Command: command}
				if _, err := source.Command(ctx, request); err != nil {
					t.Fatal(err)
				}
				if _, err := source.Command(ctx, request); err != nil {
					t.Fatalf("replay rejected: %v", err)
				}
			}
			after, err := source.store.Get(ctx, before.Authority.Entity)
			if err != nil || !target.owns(after) || after.State.Position != command.Vector ||
				after.Authority.Epoch != before.Authority.Epoch+1 || after.State.Version != before.State.Version+1 ||
				after.Migration == nil || after.Migration.Stage != authority.Forwarding || len(after.Timers) != 0 ||
				source.load.handoffBatches.Load() != 0 {
				t.Fatalf("business move did not use the scalar protocol: %+v, %v", after, err)
			}
			key, err := operationKey(receiptPrefix, id, command)
			if err != nil {
				t.Fatal(err)
			}
			if found, err := source.store.LookupReceipt(ctx, before.Authority.Entity, *key); err != nil || !found {
				t.Fatalf("missing business receipt: %t, %v", found, err)
			}
		})
	}
}
