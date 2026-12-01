package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestCompactVelocityReceiptPlacementMode(t *testing.T) {
	for _, test := range []struct {
		name     string
		standbys []mesh.Standby
		mode     string
	}{
		{name: "fixed", mode: stickyMotionPageGuardWideCompactReceiptMode},
		{name: "standby", standbys: []mesh.Standby{{Cell: "west", Node: "spare"}}, mode: stickyMotionPageGuardWideCompactReceiptStandbyMode},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			backend := authoritykv.NewMemory()
			shape := stickyBoundaryShape()
			if _, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, "legacy", shape, test.standbys); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts(ctx, backend, "legacy", shape, test.standbys); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("compact receipts adopted an old registry: %v", err)
			}
			raw, err := New(backend, "compact")
			if err != nil {
				t.Fatal(err)
			}
			store, err := OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts(ctx, backend, "compact", shape, test.standbys)
			if err != nil {
				t.Fatal(err)
			}
			value, exists, err := backend.Get(ctx, store.placementModeKey())
			var descriptor struct {
				Mode string `json:"mode"`
			}
			if err != nil || !exists || json.Unmarshal(value.Data, &descriptor) != nil || descriptor.Mode != test.mode {
				t.Fatalf("stored placement mode=%s want=%s err=%v", descriptor.Mode, test.mode, err)
			}
			if _, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, backend, "compact", shape, test.standbys); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("old wide roster opener accepted the new marker: %v", err)
			}
			probe := store.prefix + "absent-marker-write"
			ok, err := raw.transact(ctx, nil, []authoritykv.Write{{Key: probe, Data: []byte{1}}})
			if ok || !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("raw absent-marker fence applied=%t err=%v", ok, err)
			}
			if _, exists, err = backend.Get(ctx, probe); exists || err != nil {
				t.Fatalf("fenced raw store wrote a value: %t %v", exists, err)
			}
			reopened, err := OpenExistingMotionPageTopology(ctx, backend, "compact")
			if err != nil || !reopened.compactVelocityReceipts || !reopened.stickyMotionRosterStamp ||
				reopened.hasStickyMotionPageStandby() != (len(test.standbys) > 0) {
				t.Fatalf("inspection failed to reopen the compact layout: %v", err)
			}
		})
	}
}

func TestCompactVelocityReceiptAtomicWarmColdReplay(t *testing.T) {
	ctx := context.Background()
	backend := &rosterStampTestBackend{stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts(ctx, backend, t.Name(), stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "compact-velocity-receipt")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	condition := entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true}
	var inputs []MotionVelocityInput
	for i := range 2 {
		row, err := store.Create(ctx, actor, entity.Spec{Kind: "player",
			Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{"health": {Data: []byte("1"), Public: true}}})
		if err != nil {
			t.Fatal(err)
		}
		command := entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1}}
		if i == 1 {
			command.ExpectedVersion = row.State.Version // This extra field requires the existing JSON codec.
		}
		inputs = append(inputs, MotionVelocityInput{Key: commandKey("移动:"+strings.Repeat("a", 64), "warm"), Command: command, Condition: condition})
	}
	writer, rows := guardedMotionSample(t, store, index, actor, 2)
	now := time.Now()
	updated, applied, err := writer.TryCommitPageGuardedInputs(ctx, rows, inputs, now, time.Second, nil)
	if err != nil || !applied || len(updated) != 2 {
		t.Fatalf("warm commit applied=%t rows=%d err=%v", applied, len(updated), err)
	}
	warmRevision := updated[0].Revision
	receiptAt := func(input MotionVelocityInput, binary bool, revision int64) {
		t.Helper()
		id := input.Command.Target
		key := store.receiptKey(id, input.Key.ID)
		value, found, err := backend.Get(ctx, key)
		if err != nil || !found || value.Revision != revision ||
			bytes.HasPrefix(value.Data, []byte(compactVelocityReceiptMagic)) != binary {
			t.Fatalf("wrong receipt codec or commit revision for %d: %t %v", id, found, err)
		}
		entry, err := store.readReceipt(value, key, id, input.Key.ID)
		if err != nil || entry.Version == 0 || entry.Effect == nil || !equalCommand(*entry.Effect, input.Command) || entry.Digest != input.Key.Digest {
			t.Fatalf("receipt replay lost fields: %+v %v", entry, err)
		}
		if binary {
			if _, err := readReceipt(value, id, input.Key.ID); err == nil {
				t.Fatal("old receipt reader accepted compact velocity data")
			}
		}
	}
	for i, updatedRow := range updated {
		if updatedRow.Revision != warmRevision || updatedRow.State.Position.X != 1 || updatedRow.State.Velocity.X != -1 {
			t.Fatalf("warm input lost its fixed step: %+v", updatedRow.State)
		}
		receiptAt(inputs[i], i == 0, warmRevision)
	}
	cold, coldInput := createColdVelocityUnit(t, store, actor)
	coldInput.Key = commandKey("冷启动/"+strings.Repeat("b", 64), "cold")
	backend.loseStampedWrite = true
	started, applied, err := store.TryCommitColdVelocities(ctx, actor, "west", writer.TopologyRevision(), []MotionVelocityInput{coldInput})
	if applied || len(started) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("cold lost acknowledgement reported as confirmed: %t %+v %v", applied, started, err)
	}
	stored, err := store.Get(ctx, cold.Authority.Entity)
	if err != nil || stored.State.Velocity != coldInput.Command.Vector || stored.State.Position != cold.State.Position ||
		stored.State.Version != cold.State.Version+1 || stored.Revision <= warmRevision {
		t.Fatalf("cold state did not commit once with its original position: %+v %v", stored, err)
	}
	receiptAt(coldInput, true, stored.Revision)
	for _, key := range []string{store.workKey(actor.Node, cold.Authority.Entity), store.motionPages.baseGuardKey(actor.Node, cold.Authority.Entity)} {
		value, found, err := backend.Get(ctx, key)
		if err != nil || !found || value.Revision != stored.Revision {
			t.Fatalf("cold receipt did not share guard/marker revision: %+v %v", value, err)
		}
	}
	assertRosterStamp(t, store, actor.Node, stored.Revision)
	reopened, err := OpenExistingMotionPageTopology(ctx, backend, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range append(inputs, coldInput) {
		id := input.Command.Target
		if _, replayed, err := reopened.CommitGuardedLocalVelocity(ctx, actor, "west", input.Key, input.Command, input.Condition); err != nil || !replayed {
			t.Fatalf("idempotent replay failed for %d: %t %v", id, replayed, err)
		}
		conflicting := commandKey(input.Key.ID, "different payload")
		if found, err := reopened.LookupReceipt(ctx, id, conflicting); found || !errors.Is(err, ErrOperationConflict) {
			t.Fatalf("duplicate ID admitted a different digest: %t %v", found, err)
		}
	}
	selection := []ReceiptSelection{{Entity: cold.Authority.Entity, ID: coldInput.Key.ID}}
	report, err := reopened.InspectReceipts(ctx, selection)
	if err != nil || report.MemberID != 0 || len(report.Receipts) != 1 || report.Receipts[0].Digest != coldInput.Key.Digest {
		t.Fatalf("receipt inspection did not decode compact proof: %+v %v", report, err)
	}
	raw, err := New(backend, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	probe, err := raw.InspectReceipts(ctx, selection)
	if err != nil || probe.ClusterID != report.ClusterID || probe.SnapshotRevision != report.SnapshotRevision ||
		len(probe.Receipts) != 1 || probe.Receipts[0] != report.Receipts[0] {
		t.Fatalf("raw inspection of compact receipt differs from reopened store: %+v %v", probe, err)
	}
	receiptKey := store.receiptKey(cold.Authority.Entity, coldInput.Key.ID)
	receiptValue, found, err := backend.Get(ctx, receiptKey)
	if err != nil || !found {
		t.Fatalf("cold receipt is missing: %t %v", found, err)
	}
	receiptValue.Data[len(receiptValue.Data)-1] ^= 1
	backend.exactOverride = &authoritykv.IdentifiedSnapshot{
		Values: []authoritykv.Value{receiptValue}, Revision: report.SnapshotRevision, ClusterID: report.ClusterID, MemberID: 17,
	}
	corrupt, err := raw.InspectReceipts(ctx, selection)
	backend.exactOverride = nil
	if err == nil || corrupt.MemberID != 0 || len(corrupt.Receipts) != 0 {
		t.Fatalf("corrupt receipt yielded proof: %+v %v", corrupt, err)
	}
	if _, err := reopened.ReplayJournal(ctx, 0, func(JournalEntry) error { return nil }); !errors.Is(err, ErrJournalDuplicateRevision) {
		t.Fatalf("old revision-only cursor changed its duplicate semantics: %v", err)
	}
	first := JournalCursor{Revision: warmRevision, Entity: inputs[0].Command.Target, ID: inputs[0].Key.ID}
	var entries []JournalEntry
	last, err := reopened.ReplayJournalFrom(ctx, first, func(entry JournalEntry) error {
		entries = append(entries, entry)
		return nil
	})
	if err != nil || len(entries) != 2 || entries[0].Entity != inputs[1].Command.Target ||
		entries[0].Revision != warmRevision || entries[1].Entity != cold.Authority.Entity ||
		last != (JournalCursor{Revision: stored.Revision, Entity: cold.Authority.Entity, ID: coldInput.Key.ID}) {
		t.Fatalf("mixed compact/JSON cursor lost receipt ordering: %+v %+v %v", entries, last, err)
	}
}
