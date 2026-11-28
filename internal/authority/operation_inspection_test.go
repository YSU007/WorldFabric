package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type operationInspectionKV struct {
	*authoritykv.Memory
	inspect          bool
	getCalls         int
	listCalls        int
	snapshotCalls    [][]string
	after            func()
	err              error
	unexpectedResult *authoritykv.Value
}

func (kv *operationInspectionKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if kv.inspect {
		kv.getCalls++
	}
	return kv.Memory.Get(ctx, key)
}

func (kv *operationInspectionKV) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	rows, _, err := kv.ListRevision(ctx, prefix)
	return rows, err
}

func (kv *operationInspectionKV) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	if kv.inspect {
		kv.listCalls++
	}
	return kv.Memory.ListRevision(ctx, prefix)
}

func (kv *operationInspectionKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	if !kv.inspect {
		return kv.Memory.GetMany(ctx, keys)
	}
	kv.snapshotCalls = append(kv.snapshotCalls, slices.Clone(keys))
	if kv.err != nil {
		return nil, kv.err
	}
	rows, err := kv.Memory.GetMany(ctx, keys)
	if kv.after != nil {
		kv.after()
	}
	if kv.unexpectedResult != nil {
		rows = append(rows, *kv.unexpectedResult)
	}
	return rows, err
}

func TestInspectOperationsKeepsCanonicalStateAndReceiptsInOneSnapshot(t *testing.T) {
	ctx := context.Background()
	kv := &operationInspectionKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	start := createAt(t, s, owner, 2)
	id := start.Authority.Entity
	effect := entity.Command{
		Target: id, Kind: entity.SetComponent, Key: "private-component",
		Component: entity.Component{Data: []byte("private effect")},
	}
	local, err := entity.Restore(start.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := local.Apply(effect); err != nil {
		t.Fatal(err)
	}
	legacy, applied, skipped, concurrent := commandKey("old", "legacy payload"), commandKey("current", "applied"),
		commandKey("skipped", "condition failed"), commandKey("later/并发", "concurrent")
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: s.receiptKey(id, legacy.ID), Data: []byte(legacy.Digest)}}); !ok || err != nil {
		t.Fatalf("seed legacy receipt: %v", err)
	}
	appliedRecord, err := s.Commit(ctx, owner, start, Update{State: local.Snapshot(), Key: &applied, Effect: &effect})
	if err != nil {
		t.Fatal(err)
	}
	latest, err := s.Commit(ctx, owner, appliedRecord, Update{State: appliedRecord.State, Key: &skipped, Outcome: Skipped, Effect: &effect})
	if err != nil {
		t.Fatal(err)
	}
	legacyRow, found, err := kv.Get(ctx, s.receiptKey(id, legacy.ID))
	if !found || err != nil {
		t.Fatalf("read legacy fixture: %t %v", found, err)
	}
	kv.after = func() {
		other := &Store{kv: kv.Memory, prefix: s.prefix, placementWriteFence: s.placementWriteFence}
		next, err := other.Commit(ctx, owner, latest, Update{State: moving(latest.State, 3), Key: &concurrent})
		if err != nil || next.Revision <= latest.Revision {
			t.Fatalf("commit between exact snapshot and result: %+v %v", next, err)
		}
	}
	ids := []string{concurrent.ID, legacy.ID, skipped.ID, applied.ID}
	kv.inspect = true
	got, err := s.InspectOperations(ctx, id, ids)
	if err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{s.recordKey(id), s.topologyKey()}
	for _, command := range ids {
		wantKeys = append(wantKeys, s.receiptKey(id, command))
	}
	if !reflect.DeepEqual(kv.snapshotCalls, [][]string{wantKeys}) || kv.getCalls != 0 || kv.listCalls != 0 {
		t.Fatalf("inspection mixed reads: exact=%v get=%d list=%d", kv.snapshotCalls, kv.getCalls, kv.listCalls)
	}
	wantReceipts := []InspectedReceipt{
		{ID: concurrent.ID},
		{ID: legacy.ID, Found: true, Revision: legacyRow.Revision, Outcome: Legacy},
		{ID: skipped.ID, Found: true, Revision: latest.Revision, Outcome: Skipped, Owner: owner.Node, Epoch: latest.Authority.Epoch, Version: latest.State.Version, ViewVersion: latest.State.ViewVersion},
		{ID: applied.ID, Found: true, Revision: appliedRecord.Revision, Outcome: Applied, Owner: owner.Node, Epoch: appliedRecord.Authority.Epoch, Version: appliedRecord.State.Version, ViewVersion: appliedRecord.State.ViewVersion},
	}
	if got.Entity != id || got.Node != owner.Node || got.RecordRevision != latest.Revision || got.Version != latest.State.Version ||
		got.ViewVersion != latest.State.ViewVersion || got.Deleted || got.Position != latest.State.Position ||
		!slices.Equal(got.Receipts, wantReceipts) {
		t.Fatalf("incorrect evidence: %+v", got)
	}
}

func TestInspectOperationsHonorsPublishedTopologyAndTombstones(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, owner, _ := setupTopology(t, kv)
	active := createAt(t, s, owner, 2)
	removed := createAt(t, s, owner, 4)
	key := commandKey("removed", "despawn")
	if _, err := s.Commit(ctx, owner, removed, Update{State: removed.State, Key: &key, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	top, err := s.Topology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := json.Marshal(topologyRecord{Topology: top, Admission: &topologyAdmission{
		ChangeID: "publication", FrozenCells: []foundation.CellID{active.Authority.Cell},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: s.topologyKey(), Data: frozen}}); !ok || err != nil {
		t.Fatalf("freeze fixture: %v", err)
	}
	if got, err := s.InspectOperations(ctx, active.Authority.Entity, []string{key.ID}); !errors.Is(err, ErrFrozen) || got.Entity != 0 {
		t.Fatalf("published layout fence was bypassed: %+v %v", got, err)
	}
	if got, err := s.InspectOperations(ctx, removed.Authority.Entity, []string{key.ID}); err != nil || !got.Deleted || len(got.Receipts) != 1 || !got.Receipts[0].Found {
		t.Fatalf("tombstone evidence unavailable: %+v %v", got, err)
	}
	if got, err := s.InspectOperations(ctx, 900, []string{key.ID}); !errors.Is(err, ErrNotFound) || got.Entity != 0 {
		t.Fatalf("missing entity was accepted: %+v %v", got, err)
	}
}

func TestInspectOperationsRejectsUnboundedAndUnprovenEvidence(t *testing.T) {
	ctx := context.Background()
	kv := &operationInspectionKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	start := createAt(t, s, owner, 2)
	id := start.Authority.Entity
	kv.inspect = true
	for _, ids := range [][]string{nil, {""}, {"same", "same"}, {strings.Repeat("x", 257)}, {string([]byte{255})}, make([]string, MaxInspectedOperations+1)} {
		if _, err := s.InspectOperations(ctx, id, ids); !errors.Is(err, ErrConflict) {
			t.Errorf("invalid selection accepted: %v", err)
		}
	}
	unscoped := &Store{kv: struct{ authoritykv.Store }{kv}, prefix: s.prefix, placementWriteFence: s.placementWriteFence}
	if _, err := unscoped.InspectOperations(ctx, id, []string{"present"}); !errors.Is(err, ErrOperationInspectionUnsupported) {
		t.Errorf("unscoped store: %v", err)
	}
	if len(kv.snapshotCalls) != 0 || kv.getCalls != 0 || kv.listCalls != 0 {
		t.Fatal("invalid or unsupported requests accessed the backend")
	}
	const privateError = "https://private-storage.example/ exposed body"
	kv.err = fmt.Errorf("%w: %s", authoritykv.ErrReadLimit, privateError)
	if got, err := s.InspectOperations(ctx, id, []string{"present"}); !errors.Is(err, authoritykv.ErrReadLimit) || strings.Contains(err.Error(), privateError) || got.Entity != 0 {
		t.Fatalf("limited evidence falsely accepted or unsanitized: %+v %v", got, err)
	}
	kv.err = nil
	kv.unexpectedResult = &authoritykv.Value{Key: s.recordKey(id), Revision: start.Revision, Data: []byte(privateError)}
	if got, err := s.InspectOperations(ctx, id, []string{"present"}); err == nil || strings.Contains(err.Error(), privateError) || got.Entity != 0 {
		t.Fatalf("malformed response falsely accepted or unsanitized: %+v %v", got, err)
	}
	kv.unexpectedResult = nil
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: s.receiptKey(id, "present"), Data: []byte(privateError)}}); !ok || err != nil {
		t.Fatalf("invalid fixture: %v", err)
	}
	if got, err := s.InspectOperations(ctx, id, []string{"present"}); err == nil || strings.Contains(err.Error(), privateError) || got.Entity != 0 {
		t.Fatalf("malformed receipt falsely accepted or unsanitized: %+v %v", got, err)
	}
	if len(kv.snapshotCalls) != 3 || kv.getCalls != 0 || kv.listCalls != 0 {
		t.Fatalf("inspection fell back after failure: exact=%d get=%d list=%d", len(kv.snapshotCalls), kv.getCalls, kv.listCalls)
	}
}
