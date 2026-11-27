package authority

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type geometryCrashKV struct {
	*authoritykv.Memory
	progressKey string
	dropStage   bool
}

func (k *geometryCrashKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	ok, err := k.Memory.Transact(ctx, checks, writes)
	if !ok || err != nil || !k.dropStage {
		return ok, err
	}
	for _, write := range writes {
		if write.Key != k.progressKey || write.Delete {
			continue
		}
		var change geometryTransition
		if err := json.Unmarshal(write.Data, &change); err != nil {
			return false, err
		}
		if change.Written {
			k.dropStage = false
			return false, authoritykv.ErrResultUnknown
		}
	}
	return ok, err
}

func TestGeometryResumesAfterUnknownPageAndTargetRestart(t *testing.T) {
	ctx := context.Background()
	kv := &geometryCrashKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	openWorkIndex(t, s)
	entries := make([]Record, 2*standbyPageSize)
	for i := range entries {
		entries[i] = addTimer(t, s, west, createAt(t, s, west, 8))
	}
	stays := createAt(t, s, west, 1)
	oldEast := createAt(t, s, east, 12)
	command := commandKey("before-fault", "previous settlement")
	var err error
	entries[0], err = s.Commit(ctx, west, entries[0], Update{State: entries[0].State, Timers: entries[0].Timers, Key: &command})
	if err != nil {
		t.Fatal(err)
	}

	kv.progressKey, kv.dropStage = s.geometryKey(), true
	plan := mesh.TopologyPlan{ID: "split-target-restarted", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node), Staged: true}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("expected to stop after an applied page lost its ACK: %v", err)
	}
	progress, err := s.TopologyProgress(ctx)
	if err != nil || progress.Phase != geometryStage || progress.Processed != standbyPageSize {
		t.Fatalf("lost response did not preserve progress: %+v %v", progress, err)
	}
	if err := s.CancelTopology(ctx, plan.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("cancel can allow writes after an applied page: %v", err)
	}
	assertTopologyVersion(t, s, 1)
	prepared := make(map[foundation.EntityID]bool)
	for _, entry := range entries {
		if row := storedRecord(t, s, entry.Authority.Entity); row.Authority.Node == east.Node {
			prepared[entry.Authority.Entity] = true
		}
	}
	if len(prepared) != standbyPageSize {
		t.Fatalf("the first page committed %d entity records", len(prepared))
	}
	staged := storedRecord(t, s, entries[0].Authority.Entity)
	if staged.Authority.Node != east.Node {
		t.Fatal("fixture has no staged entity")
	}
	if _, err := s.GetActive(ctx, staged.Authority.Entity); !errors.Is(err, ErrFrozen) {
		t.Fatalf("stage leaked through its active authority: %v", err)
	}
	secondEast := testMember(east.Node, "east", "replacement")
	if err := s.Attach(ctx, secondEast); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(ctx, memberIdentity(secondEast), staged.Authority.Entity); !errors.Is(err, ErrFenced) &&
		!errors.Is(err, ErrFrozen) {
		t.Fatalf("member restart became active before publish: %v", err)
	}
	if _, err := s.Recover(ctx, memberIdentity(secondEast), oldEast.Authority.Entity); !errors.Is(err, ErrFrozen) {
		t.Fatalf("retained target recovered during staging: %v", err)
	}
	top, published, err := s.ResumeTopology(ctx)
	if err != nil || !published || top.ChangeID != plan.ID || top.Version != 2 {
		t.Fatalf("failed to resume with replacement target: %+v %v %v", top, published, err)
	}
	for _, entry := range entries {
		live, err := s.GetActive(ctx, entry.Authority.Entity)
		wantEpoch := entry.Authority.Epoch + 1
		if prepared[entry.Authority.Entity] {
			wantEpoch++
		}
		if err != nil || live.Authority.Epoch != wantEpoch || identity(live.Authority) != memberIdentity(secondEast) ||
			live.Fencing == entry.Fencing || !reflect.DeepEqual(live.State, entry.State) || !reflect.DeepEqual(live.Timers, entry.Timers) {
			t.Fatalf("restored entity %d has incorrect authority or state: %+v %v", entry.Authority.Entity, live, err)
		}
	}
	if live := storedRecord(t, s, stays.Authority.Entity); live.Fencing != stays.Fencing || live.Revision != stays.Revision {
		t.Fatalf("retained owner received an unnecessary rewrite: %+v", live.Authority)
	}
	if live := storedRecord(t, s, oldEast.Authority.Entity); identity(live.Authority) != memberIdentity(secondEast) || live.Authority.Epoch != oldEast.Authority.Epoch+1 {
		t.Fatalf("the target's original entities need to rebind at publication: %+v", live.Authority)
	}
	if found, err := s.LookupReceipt(ctx, entries[0].Authority.Entity, command); err != nil || !found {
		t.Fatalf("settlement receipt lost: %v %v", found, err)
	}
	replayed, err := s.ApplyTopology(ctx, plan)
	if err != nil || !reflect.DeepEqual(top, replayed) {
		t.Fatalf("change receipt was not replayed: %+v %v", replayed, err)
	}
}

func TestGeometryCancelsDrainWhenPreReadySourceIsLost(t *testing.T) {
	ctx := context.Background()
	s, source, target := setupTopology(t, authoritykv.NewMemory())
	staged, move := testHandoff(t, s, source, target, Transferring)
	plan := mesh.TopologyPlan{ID: "drain-unrecoverable-handoff", ExpectedVersion: 1,
		Assignments: topologyAssignments(6, source.Node), Staged: true}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrFrozen) {
		t.Fatalf("a live in-flight source should be allowed to drain: %v", err)
	}
	if err := s.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.ResumeTopology(ctx); !errors.Is(err, ErrTopologyCanceled) {
		t.Fatalf("unrecoverable drain should release its reservation: %v", err)
	}
	assertTopologyVersion(t, s, 1)
	if _, err := s.TopologyProgress(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unrecoverable drain kept its reservation: %v", err)
	}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrTopologyCanceled) {
		t.Fatalf("unrecoverable drain did not persist its canceled result: %v", err)
	}
	if row := storedRecord(t, s, staged.Authority.Entity); row.Migration.ID != move.ID ||
		row.Migration.Stage != Transferring || row.Authority != staged.Authority {
		t.Fatalf("cancel modified pending handoff state: %+v", row)
	}
	reattach := testMember(source.Node, "west", "drain-recovery")
	if err := s.Attach(ctx, reattach); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(ctx, memberIdentity(reattach), staged.Authority.Entity); err != nil {
		t.Fatalf("authority recovery stayed blocked after cancel: %v", err)
	}
}

func TestGeometryPreflightReservesEpochForTargetRestart(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	s, source, _ := setupTopology(t, backend)
	canMove := createAt(t, s, source, 7)
	nearLimit := createAt(t, s, source, 8)
	nearLimit.Authority.Epoch = math.MaxUint64 - 1
	raw, err := json.Marshal(nearLimit)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := backend.Transact(ctx, []authoritykv.Check{s.recordCheck(nearLimit)}, []authoritykv.Write{{
		Key: s.recordKey(nearLimit.Authority.Entity), Data: raw,
	}}); err != nil || !ok {
		t.Fatalf("write near-limit fixture: %v %v", ok, err)
	}
	plan := mesh.TopologyPlan{ID: "preflight-epoch-limit", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node), Staged: true}
	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatalf("insufficient epoch headroom did not fail preflight: %v", err)
	}
	assertTopologyVersion(t, s, 1)
	if _, err := s.TopologyProgress(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("preflight conflict retained the reservation: %v", err)
	}
	if row := storedRecord(t, s, canMove.Authority.Entity); row.Authority != canMove.Authority || row.Revision != canMove.Revision {
		t.Fatalf("preflight already wrote another entity: %+v", row.Authority)
	}
}

func TestNativeGeometryPreflightAndLargeRecordTransfer(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_STANDBY_ETCD")
	if endpoint == "" {
		t.Skip("DWE_TEST_STANDBY_ETCD points at an isolated native etcd")
	}
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(kv, "native-large-geometry-"+id)
	if err != nil {
		t.Fatal(err)
	}
	index, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west := testMember("one", "west", "geometry-west")
	east := testMember("two", "east", "geometry-east")
	for _, member := range []mesh.Member{west, east} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node)); err != nil {
		t.Fatal(err)
	}
	original, err := s.Create(ctx, memberIdentity(west), largeStandbySpec())
	if err != nil {
		t.Fatal(err)
	}
	raw, found, err := kv.Get(ctx, s.recordKey(original.Authority.Entity))
	if err != nil || !found || len(raw.Data) <= maxTopologyBytes {
		t.Fatalf("fixture does not exceed the local batch budget: %d %v %v", len(raw.Data), found, err)
	}
	plan := mesh.TopologyPlan{ID: "large-record-probe", ExpectedVersion: 1, Assignments: topologyAssignments(6, west.Node)}
	top, err := s.ApplyTopology(ctx, plan)
	if err != nil || top.Version != 2 {
		t.Fatalf("backend failed to accept preflight/probe and publish: %+v %v", top, err)
	}
	result, err := index.List(ctx, east.Node, false)
	if err != nil || len(result.Records) != 1 {
		t.Fatalf("wrong target index: %d %v", len(result.Records), err)
	}
	record := result.Records[0]
	if identity(record.Authority) != memberIdentity(east) || record.Authority.Epoch != original.Authority.Epoch+1 ||
		record.Fencing == original.Fencing || !reflect.DeepEqual(record.State, original.State) {
		t.Fatalf("authority and snapshot differ: %+v", record.Authority)
	}
	t.Logf("native etcd proved and transferred %d raw record bytes alongside work index and progress", len(raw.Data))
}
