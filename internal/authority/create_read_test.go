package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type createReadWitness struct {
	*authoritykv.Memory
	batches [][]string
	probes  []string
	before  func([]authoritykv.Check)
}

func (kv *createReadWitness) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	kv.probes = append(kv.probes, key)
	return kv.Memory.Get(ctx, key)
}

func (kv *createReadWitness) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	kv.batches = append(kv.batches, slices.Clone(keys))
	return kv.Memory.GetMany(ctx, keys)
}

func (kv *createReadWitness) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if kv.before != nil {
		before := kv.before
		kv.before = nil
		before(checks)
	}
	return kv.Memory.Transact(ctx, checks, writes)
}

func TestCreateReadsGuardsTogetherAndRetriesOnSequenceChange(t *testing.T) {
	ctx := context.Background()
	kv := &createReadWitness{Memory: authoritykv.NewMemory()}
	store, source, _ := setupTopology(t, kv)
	guards := []string{store.memberKey(source.Node), store.topologyKey(), store.nextIDKey()}
	firstID := foundation.EntityID(1)
	expectChecks := []authoritykv.Check{{Key: store.recordKey(firstID)}, {Key: store.placementModeKey()}}
	for _, key := range guards {
		value, _, err := kv.Memory.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		expectChecks = append(expectChecks, authoritykv.Check{Key: key, Revision: value.Revision})
	}
	kv.batches, kv.probes = nil, nil
	kv.before = func(checks []authoritykv.Check) {
		if len(checks) != len(expectChecks) {
			t.Fatalf("allocation compared %d keys, want %d", len(checks), len(expectChecks))
		}
		for _, check := range expectChecks {
			if !slices.Contains(checks, check) {
				t.Fatalf("allocation did not compare the sampled key: %+v", check)
			}
		}
		// Reserve more IDs after the initial snapshot and before its CAS.
		applied, err := kv.Memory.Transact(ctx, []authoritykv.Check{{Key: store.nextIDKey()}},
			[]authoritykv.Write{{Key: store.nextIDKey(), Data: []byte("40")}})
		if err != nil || !applied {
			t.Fatalf("concurrent allocation floor: %t, %v", applied, err)
		}
	}
	row, err := store.Create(ctx, source, entity.Spec{Kind: "settlement", Position: foundation.Vec2{X: 2}})
	if err != nil || row.Authority.Entity != 41 {
		t.Fatalf("create after sequence conflict: entity=%d, %v", row.Authority.Entity, err)
	}
	if _, found, err := kv.Memory.Get(ctx, store.recordKey(firstID)); err != nil || found {
		t.Fatalf("failed allocation left a record: found=%t, %v", found, err)
	}
	if len(kv.batches) != 2 {
		t.Fatalf("expected one guard snapshot per attempt, got %v", kv.batches)
	}
	for _, batch := range kv.batches {
		if !slices.Equal(batch, guards) {
			t.Fatalf("allocation guards used different snapshots: %v", kv.batches)
		}
	}
	if !slices.Contains(kv.probes, store.placementModeKey()) {
		t.Fatalf("retry omitted the mode probe after a rejected comparison: %v", kv.probes)
	}
	for _, guard := range guards {
		if slices.Contains(kv.probes, guard) {
			t.Fatalf("allocation read guard %q separately: %v", guard, kv.probes)
		}
	}
}

func TestCreateRejectsMalformedIdentityBeforeReadingStore(t *testing.T) {
	ctx := context.Background()
	kv := &createReadWitness{Memory: authoritykv.NewMemory()}
	store, err := New(kv, "invalid-create-identity")
	if err != nil {
		t.Fatal(err)
	}
	actor := mesh.Identity{Node: "one"}
	_, err = store.Create(ctx, actor, entity.Spec{Kind: "settlement"})
	if !errors.Is(err, ErrNoMember) || len(kv.batches) != 0 || len(kv.probes) != 0 {
		t.Fatalf("malformed identity read storage: gets=%v batches=%v err=%v", kv.probes, kv.batches, err)
	}
}
