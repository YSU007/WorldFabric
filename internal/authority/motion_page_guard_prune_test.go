package authority

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func TestGuardedOverlayPrune(t *testing.T) {
	for _, tc := range []struct {
		name           string
		prune          bool
		onlyBaseWrites bool
		reject         bool
		unknown        bool
	}{
		{name: "disabled"}, {name: "acknowledged", prune: true},
		{name: "no-page-write", prune: true, onlyBaseWrites: true},
		{name: "guard-conflict", prune: true, reject: true},
		{name: "unknown", prune: true, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, index, actor, backend := guardedMotionFixtureWithWire(t, true)
			create := func(spec entity.Spec) Record {
				t.Helper()
				record, err := store.Create(ctx, actor, spec)
				if err != nil {
					t.Fatal(err)
				}
				return record
			}
			stop := func(at float64) Record {
				return create(entity.Spec{Kind: "mover", Position: foundation.Vec2{X: at}, Velocity: foundation.Vec2{X: -1}})
			}
			warm := func() MotionVelocityInput {
				row := create(entity.Spec{Kind: "player", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
					Components: map[string]entity.Component{"health": {Data: []byte("1"), Public: true}}})
				return MotionVelocityInput{
					Key:       commandKey("prune", "move"),
					Condition: entity.PublicUintCondition{Kind: "player", Key: "health", NonZero: true},
					Command:   entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}},
				}
			}
			firstStop, firstInput := stop(1.5), warm()
			sibling := createMover(t, store, actor, 4)
			lastInput, lastStop := warm(), stop(1.75)
			untouched := createMover(t, store, actor, 5)
			writer, rows := guardedMotionSample(t, store, index, actor, 6)
			now := time.Now()
			if _, applied, err := writer.TryCommitPageGuarded(ctx, rows, now, time.Second, nil); err != nil || !applied {
				t.Fatalf("initial overlays: applied=%t error=%v", applied, err)
			}
			key := store.motionPages.pageKey(actor.Node, firstStop.Authority.Entity)
			getPage := func() authoritykv.Value {
				t.Helper()
				raw, exists, err := backend.Get(ctx, key)
				if err != nil || !exists {
					t.Fatalf("read physical page: found=%t err=%v", exists, err)
				}
				return raw
			}
			before := getPage()
			writer, rows = guardedMotionSample(t, store, index, actor, 6)
			priorPage := rows[0].tickBase.compactPage.page
			if len(priorPage.rows) != 6 {
				t.Fatalf("seeded page has %d overlays", len(priorPage.rows))
			}
			writer.EnableGuardedStops()
			var pruned, saved uint64
			if tc.prune {
				writer.EnableGuardedOverlayPrune(func(rows, bytes uint64) {
					pruned += rows
					saved += bytes
				})
			}
			candidates, inputs := rows[:5], []MotionVelocityInput{firstInput, lastInput}
			if tc.onlyBaseWrites {
				candidates, inputs = rows[:2], inputs[:1]
			}
			if tc.reject {
				backend.beforeCAS = func() {
					guard := store.motionPages.baseGuardKey(actor.Node, firstStop.Authority.Entity)
					ok, err := backend.compactVelocityBackend.Transact(ctx, nil, []authoritykv.Write{{Key: guard, Data: []byte{1}}})
					if err != nil || !ok {
						t.Fatalf("racing guard update failed: %t %v", ok, err)
					}
				}
			}
			if tc.unknown {
				backend.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
					if err != nil || !applied || revision <= before.Revision {
						t.Fatalf("bad durable witness: %t %d %v", applied, revision, err)
					}
					return applied, revision, context.DeadlineExceeded
				}
			}
			attempts := backend.attempts
			tailBefore := writer.compactTail.check
			result, applied, err := writer.TryCommitPageGuardedInputs(ctx, candidates, inputs, now, time.Second, nil)
			raw := getPage()
			if backend.attempts != attempts+1 || len(priorPage.rows) != 6 ||
				priorPage.rows[4].id != lastStop.Authority.Entity || priorPage.rows[5].id != untouched.Authority.Entity {
				t.Fatal("guarded path retried or changed the shared sampling page")
			}
			if tc.unknown || tc.reject {
				if applied || len(result) != 0 || (tc.unknown != errors.Is(err, authoritykv.ErrResultUnknown)) ||
					(tc.reject && err != nil) || writer.compactTail.check != tailBefore || pruned != 0 || saved != 0 {
					t.Fatalf("unconfirmed result advanced local proof: %t %+v, evidence=%d/%d, error=%v", applied, result, pruned, saved, err)
				}
			} else if err != nil || !applied || len(result) != len(candidates) {
				t.Fatalf("guarded result: %t rows=%d error=%v", applied, len(result), err)
			}
			if tc.onlyBaseWrites || tc.reject {
				if raw.Revision != before.Revision || !bytes.Equal(raw.Data, before.Data) || saved != 0 || pruned != 0 {
					t.Fatal("base-only or rejected commit rewrote a page")
				}
				if tc.reject {
					return
				}
			}
			first := storedRecord(t, store, firstStop.Authority.Entity)
			if first.State.Position.X != .5 || first.State.Velocity.X != 0 {
				t.Fatal("stop lost the last overlaid position")
			}
			for _, input := range inputs {
				id := input.Command.Target
				committed := storedRecord(t, store, id)
				receipt := store.receiptKey(id, input.Key.ID)
				value, found, err := backend.Get(ctx, receipt)
				if err != nil || !found || value.Revision != committed.Revision {
					t.Fatalf("receipt is missing its atomic base revision: %d -> %d %v", value.Revision, committed.Revision, err)
				}
				r, err := readReceipt(value, id, input.Key.ID)
				if err != nil || r.Version+1 != committed.State.Version || committed.State.Position.X != 5 {
					t.Fatalf("input receipt lost its pre-motion version: %+v -> %+v %v", r, committed.State, err)
				}
			}
			if tc.onlyBaseWrites {
				return
			}
			page, err := decodeCompactMotionPage(raw.Data)
			if err != nil {
				t.Fatal(err)
			}
			expectedRows := 6
			if tc.prune {
				expectedRows = 2
			}
			if len(page.rows) != expectedRows {
				t.Fatalf("physical page has %d overlays, expected %d", len(page.rows), expectedRows)
			}
			// Create the unpruned value independently and compare its exact
			// wire length against the durable pruned page and its metric.
			expected := compactMotionPage{rows: slices.Clone(priorPage.rows)}
			row := rows[2].tickBase
			siblingResult := storedRecord(t, store, sibling.Authority.Entity)
			entry, err := compactEntry(row.record, siblingResult, row.physicalBase.Revision)
			if err != nil {
				t.Fatal(err)
			}
			expected.put(entry)
			full, err := expected.encodeV2()
			if err != nil {
				t.Fatal(err)
			}
			if !tc.prune {
				if !bytes.Equal(full, raw.Data) || saved != 0 || pruned != 0 {
					t.Fatal("disabled pruning changed the old page format or statistics")
				}
				return
			}
			if page.rows[0] != entry || page.rows[1] != priorPage.rows[5] {
				t.Fatal("pruning removed or changed an unrelated or newly written overlay")
			}
			if unchangedCompactEntry(first.Authority.Entity, rows[0].tickBase.physicalBase.Revision, priorPage, page) ||
				!unchangedCompactEntry(first.Authority.Entity, first.Revision, priorPage, page) {
				t.Fatal("tail comparisons did not distinguish a stale sample from the new physical base")
			}
			if !tc.unknown && (pruned != 4 || saved != uint64(len(full)-len(raw.Data)) ||
				writer.compactTail.check.Revision != raw.Revision || !slices.Equal(writer.compactTail.page.rows, page.rows)) {
				t.Fatalf("invalid acknowledged effect: %d overlays %d bytes tail=%+v", pruned, saved, writer.compactTail)
			}
			t.Logf("four superseded overlays: %d -> %d encoded bytes (%d saved)", len(full), len(raw.Data), len(full)-len(raw.Data))
		})
	}
}

func TestSupersededV2OverlayByteDifferenceAtIDVarintBoundary(t *testing.T) {
	page := compactMotionPage{}
	for _, id := range []foundation.EntityID{1, 127, 128, 129, 16384} {
		page.put(compactMotionEntry{id: id, epoch: 1, baseRevision: 100, version: 300, viewVersion: 200, fence: [16]byte{1}})
	}
	before, err := page.encodeV2()
	if err != nil {
		t.Fatal(err)
	}
	if saved := page.removeSupersededV2Overlay(128, 99); saved != 0 {
		t.Fatalf("removed overlay newer than its proved physical base: bytes=%d", saved)
	}
	saved := page.removeSupersededV2Overlay(127, 100) + page.removeSupersededV2Overlay(128, 101)
	after, err := page.encodeV2()
	if err != nil {
		t.Fatal(err)
	}
	if got := len(before) - len(after); got != saved {
		t.Fatalf("successive delta boundary changes: metric=%d measured=%d", saved, got)
	}
}
