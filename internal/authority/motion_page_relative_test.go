package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestRelativeMotionPlacement(t *testing.T) {
	ctx := context.Background()
	backend := authoritykv.NewMemory()
	layout := stickyBoundaryShape()
	for _, test := range []struct {
		mode     string
		standbys []mesh.Standby
	}{
		{mode: stickyMotionPageGuardWideRelativeMode},
		{mode: stickyMotionPageGuardWideRelativeStandbyMode, standbys: []mesh.Standby{{Node: "spare", Cell: "west"}}},
	} {
		t.Run(test.mode, func(t *testing.T) {
			legacyName := "legacy-" + test.mode
			legacy, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, backend, legacyName, layout, test.standbys)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := OpenStickyMotionPageGuardTopologyWideWithRelativePages(ctx, backend, legacyName, layout, test.standbys); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("relative opener adopted a V3 namespace: %v", err)
			}
			unpinned, err := New(backend, test.mode)
			if err != nil {
				t.Fatal(err)
			}
			store, err := OpenStickyMotionPageGuardTopologyWideWithRelativePages(ctx, backend, test.mode, layout, test.standbys)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, backend, test.mode, layout, test.standbys); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("V3 opener accepted a relative namespace: %v", err)
			}
			if err := unpinned.Attach(ctx, testMember("one", "west", "unpinned")); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("a writer without the descriptor joined the relative namespace: %v", err)
			}
			marker, found, err := backend.Get(ctx, store.placementModeKey())
			var descriptor struct{ Mode string }
			if err != nil || !found || json.Unmarshal(marker.Data, &descriptor) != nil || descriptor.Mode != test.mode {
				t.Fatalf("wrong descriptor: %+v, found=%t, err=%v", descriptor, found, err)
			}
			reopened, err := OpenExistingMotionPageTopology(ctx, backend, test.mode)
			if err != nil {
				t.Fatal(err)
			}
			pages := reopened.motionPages
			if pages.relativeBounds == nil || *pages.relativeBounds != layout.Bounds || !pages.losslessPages || pages.pageWidth != WideMotionPageWidth ||
				!reopened.compactVelocityReceipts || !reopened.stickyMotionRosterStamp ||
				reopened.hasStickyMotionPageStandby() != (len(test.standbys) != 0) ||
				pages.pagePrefix[len(store.prefix):] == legacy.motionPages.pagePrefix[len(legacy.prefix):] ||
				pages.baseGuardPrefix[len(store.prefix):] == legacy.motionPages.baseGuardPrefix[len(legacy.prefix):] {
				t.Fatal("recovery did not reconstruct the pinned V5 key families and policy")
			}
		})
	}
}

func TestRelativeMotionGuardedLifecycle(t *testing.T) {
	ctx := context.Background()
	identified := &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()}
	backend := &losslessRuntimeTestBackend{
		compactVelocityWitness: &compactVelocityWitness{compactVelocityBackend: identified},
		IdentifiedStore:        identified,
		prefix:                 identified,
	}
	store, err := OpenStickyMotionPageGuardTopologyWideWithRelativePages(ctx, backend, t.Name(), stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	member, targetMember := testMember("one", "west", "relative-source"), testMember("two", "east", "relative-target")
	for _, item := range []mesh.Member{member, targetMember} {
		if err := store.Attach(ctx, item); err != nil {
			t.Fatal(err)
		}
	}
	actor := memberIdentity(member)
	warm, input := createColdVelocityUnit(t, store, actor)
	top, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cold, ok, err := store.TryCommitColdVelocities(ctx, actor, member.Cell, top.Revision, []MotionVelocityInput{input})
	if !ok || err != nil || len(cold) != 1 || cold[0].State.Position != warm.State.Position {
		t.Fatalf("cold input did not rebind canonical velocity at existing coordinates: %t %v", ok, err)
	}
	pure, err := store.Create(ctx, actor, entity.Spec{Kind: "mover",
		Position: foundation.Vec2{X: 2, Y: math.Copysign(0, -1)}, Velocity: foundation.Vec2{X: 1.37, Y: math.Copysign(0, -1)}})
	if err != nil {
		t.Fatal(err)
	}
	edge, err := store.Create(ctx, actor, entity.Spec{Kind: "mover",
		Position: foundation.Vec2{X: .075}, Velocity: foundation.Vec2{X: -1}})
	if err != nil {
		t.Fatal(err)
	}
	step := mesh.RelativeMotionPageStep
	now := time.Unix(400, 0)
	readPage := func() motionPageValue {
		t.Helper()
		key := store.motionPages.pageKey(actor.Node, pure.Authority.Entity)
		raw, found, err := backend.Get(ctx, key)
		if err != nil || !found || len(raw.Data) < 4 || binary.BigEndian.Uint32(raw.Data) != motionPageReplayV5 {
			t.Fatalf("missing physical V5 page: found=%t err=%v", found, err)
		}
		page, err := store.motionPages.decodePageValue(key, raw, pure.Authority.Entity)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	assertSteps := func(page motionPageValue, r Record, steps uint8, revision int64) {
		t.Helper()
		row, found := page.page.lookup(r.Authority.Entity)
		if !found || row.steps != steps || row.baseRevision != revision {
			t.Fatalf("entity %d row=%+v found=%t, want step=%d base=%d", r.Authority.Entity, row, found, steps, revision)
		}
	}
	sample := func() (*MotionWriter, []Record) {
		t.Helper()
		rows, _, _, err := index.ListForCompactMotionGuardReuse(ctx, actor)
		if err != nil || len(rows.Records) < 2 {
			t.Fatalf("work sample: rows=%d err=%v", len(rows.Records), err)
		}
		writer, err := store.PrepareMotion(ctx, actor)
		if err != nil {
			t.Fatal(err)
		}
		writer.EnableGuardedStops()
		return writer, rows.Records
	}
	writer, rows := sample()
	input.Key = commandKey("warm", "replacement velocity")
	input.Command.Vector.X = 3
	first, used, err := writer.TryCommitPageGuardedInputs(ctx, rows, []MotionVelocityInput{input}, now, step, nil)
	if err != nil || !used || len(first) != 3 {
		t.Fatalf("mixed warm/relative transaction: used=%t rows=%d err=%v", used, len(first), err)
	}
	page := readPage()
	if _, found := page.page.lookup(warm.Authority.Entity); found {
		t.Fatal("warm input must supersede the base instead of encoding relative position")
	}
	assertSteps(page, pure, 1, pure.Revision)
	assertSteps(page, edge, 1, edge.Revision)
	metrics := store.LosslessMotionPageMetrics()
	if metrics.RelativePages != 1 || metrics.RelativeRows != 2 || metrics.V3Pages != 0 || metrics.V2FallbackPages != 0 ||
		metrics.EncodedBytes == 0 || metrics.SavedBytes == 0 {
		t.Fatalf("mixed transaction did not count the actual V5 encoding and its V2 savings: %+v", metrics)
	}
	rawReceipt, found, err := backend.Get(ctx, store.receiptKey(warm.Authority.Entity, input.Key.ID))
	receipt, readErr := readReceipt(rawReceipt, warm.Authority.Entity, input.Key.ID)
	if err != nil || readErr != nil || !found || receipt.Version != first[0].State.Version-1 ||
		rawReceipt.Revision != first[0].Revision || first[0].State.Position.X != math.FMA(3, step.Seconds(), cold[0].State.Position.X) {
		t.Fatalf("warm input did not share a receipt for the pre-step version: %+v found=%t err=%v readErr=%v", receipt, found, err, readErr)
	}
	writer, rows = sample()
	backend.afterCAS = func(applied bool, revision int64, err error) (bool, int64, error) {
		if !applied || revision == 0 || err != nil {
			t.Fatalf("expected underlying commit before losing ACK: %t %d %v", applied, revision, err)
		}
		return true, revision, context.DeadlineExceeded
	}
	if results, used, err := writer.TryCommitPageGuarded(ctx, rows, now.Add(step), step, nil); used || results != nil ||
		!errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("relative page with unknown ACK became retryable: used=%t err=%v", used, err)
	}
	if results, used, err := writer.TryCommitPageGuarded(ctx, rows, now.Add(step), step, nil); used || results != nil || err != nil {
		t.Fatalf("a stale writer retried relative motion: used=%t err=%v", used, err)
	}
	page = readPage()
	assertSteps(page, warm, 1, first[0].Revision)
	assertSteps(page, pure, 2, pure.Revision)
	reopened, err := OpenExistingMotionPageTopology(ctx, backend, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	current := storedRecord(t, reopened, pure.Authority.Entity)
	wantX := math.FMA(1.37, step.Seconds(), math.FMA(1.37, step.Seconds(), pure.State.Position.X))
	if math.Float64bits(current.State.Position.X) != math.Float64bits(wantX) ||
		math.Float64bits(current.State.Position.Y) != math.Float64bits(pure.State.Position.Y) ||
		current.State.Version != pure.State.Version+2 || current.State.ViewVersion != pure.State.ViewVersion+2 ||
		current.Fencing != pure.Fencing || current.Revision != page.check.Revision {
		t.Fatalf("reopened projection lost exact position bits, versions or fence: %+v", current)
	}
	stopped := storedRecord(t, reopened, edge.Authority.Entity)
	if stopped.State.Position != first[2].State.Position || stopped.State.Velocity != (foundation.Vec2{}) ||
		stopped.State.Version != first[2].State.Version+1 || stopped.Revision != current.Revision {
		t.Fatalf("world-edge stop did not persist the last live position with the sibling page: %+v", stopped)
	}
	latest, err := reopened.List(ctx)
	if err != nil || len(latest) != 3 || !reflect.DeepEqual(latest[1], current) {
		t.Fatalf("logical snapshot did not materialize V5: len=%d err=%v", len(latest), err)
	}
	target := memberIdentity(targetMember)
	migration := Migration{ID: OffloadMigrationID("relative-handoff"), Target: target, TargetCell: targetMember.Cell,
		GeometryVersion: 1, Destination: current.State}
	if _, err := reopened.Begin(ctx, actor, current, migration); err != nil {
		t.Fatal(err)
	}
	id := current.Authority.Entity
	advance(t, reopened, actor, id, migration.ID, Frozen)
	advance(t, reopened, actor, id, migration.ID, Transferring)
	advance(t, reopened, target, id, migration.ID, TargetReady)
	advance(t, reopened, actor, id, migration.ID, Committing)
	moved := advance(t, reopened, target, id, migration.ID, Committed)
	if moved.Authority.Epoch != current.Authority.Epoch+1 || moved.Authority.Node != target.Node ||
		moved.Fencing == current.Fencing || !reflect.DeepEqual(moved.State, current.State) {
		t.Fatalf("handoff did not materialize exact V5 state under the new fence: %+v", moved)
	}
	if _, err := store.Commit(ctx, actor, current, Update{State: current.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("the source retained authority after handoff: %v", err)
	}
}

func TestRelativeMotionRejectsUnprovedReplay(t *testing.T) {
	base := compactMotionTestRecord()
	base.Migration, base.Timers = nil, nil
	base.State.Position.Y = 0
	result := compactMotionTestMove(t, base, 3)
	entry, err := compactEntry(base, result, base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	entry.steps, entry.position = 1, foundation.Vec2{}
	for _, test := range []struct {
		name string
		edit func(*Record, *compactMotionEntry)
		want error
	}{
		{"valid", func(*Record, *compactMotionEntry) {}, nil},
		{"epoch", func(_ *Record, e *compactMotionEntry) { e.epoch++ }, ErrFenced},
		{"fence", func(_ *Record, e *compactMotionEntry) { e.fence[0] ^= 1 }, ErrFenced},
		{"wrong base revision", func(r *Record, _ *compactMotionEntry) { r.Revision-- }, ErrMotionRecord},
		{"wrong step count", func(_ *Record, e *compactMotionEntry) { e.steps++ }, ErrMotionRecord},
		{"unsigned versions", func(_ *Record, e *compactMotionEntry) { e.version-- }, ErrMotionRecord},
		{"nonzero payload", func(_ *Record, e *compactMotionEntry) { e.position.X = 1 }, ErrMotionRecord},
		{"world stop", func(r *Record, _ *compactMotionEntry) { r.State.Velocity.X = -100 }, ErrMotionRecord},
		{"rounding no-op", func(r *Record, _ *compactMotionEntry) {
			r.State.Velocity = foundation.Vec2{X: math.SmallestNonzeroFloat64}
		}, ErrMotionRecord},
		{"timer", func(r *Record, _ *compactMotionEntry) { r.Timers = []Timer{{ID: "timer"}} }, ErrMotionRecord},
		{"handoff", func(r *Record, _ *compactMotionEntry) { r.Migration = &Migration{Stage: Forwarding} }, ErrMotionRecord},
		{"superseded", func(r *Record, _ *compactMotionEntry) {
			r.Revision++
			r.Authority.Epoch++
			r.State.Velocity = foundation.Vec2{}
		}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			state, row := base, entry
			test.edit(&state, &row)
			store := motionPageStore{relativeBounds: &topologyBounds}
			page := motionPageValue{check: authoritykv.Check{Revision: base.Revision + 2}, page: compactMotionPage{rows: []compactMotionEntry{row}}}
			got, err := store.applyPage(state, page)
			if !errors.Is(err, test.want) {
				t.Fatalf("apply = %v, want %v", err, test.want)
			}
			if state.Revision > row.baseRevision && !reflect.DeepEqual(state, got) {
				t.Fatal("stale replay row modified the replacement base")
			}
		})
	}
}

func TestRelativeMotionSelectsOnlyExactBoundedHistory(t *testing.T) {
	base := compactMotionTestRecord()
	base.Migration, base.Timers = nil, nil
	base.State.Position.Y = 0
	result := compactMotionTestMove(t, base, 3)
	entry, err := compactEntry(base, result, base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	writer := MotionWriter{worldBounds: topologyBounds, store: &Store{motionPages: &motionPageStore{relativeBounds: &topologyBounds}}}
	sample := tickBase{record: base, physicalBase: authoritykv.Check{Revision: base.Revision}}
	page := motionPageValue{}
	step := mesh.RelativeMotionPageStep
	if got := writer.relativeMotionEntry(entry, &sample, page, step); got.steps != 1 || got.position != (foundation.Vec2{}) {
		t.Fatalf("exact physical base did not generate first step: %+v", got)
	}
	if got := writer.relativeMotionEntry(entry, &sample, page, step+time.Nanosecond); got != entry {
		t.Fatal("fractional Tick bypassed V3/V2 fallback")
	}
	prior := entry
	prior.steps, prior.position = maxReplayMotionSteps-1, foundation.Vec2{}
	prior.version, prior.viewVersion = base.State.Version+foundation.Version(prior.steps), base.State.ViewVersion+foundation.Version(prior.steps)
	sample.record.State.Version, sample.record.State.ViewVersion = prior.version, prior.viewVersion
	sample.record.Revision++
	entry.version, entry.viewVersion = prior.version+1, prior.viewVersion+1
	page.page.rows = []compactMotionEntry{prior}
	if got := writer.relativeMotionEntry(entry, &sample, page, step); got.steps != maxReplayMotionSteps {
		t.Fatalf("exact history did not reach cap: %+v", got)
	}
	prior.steps++
	prior.version++
	prior.viewVersion++
	page.page.rows[0] = prior
	sample.record.State.Version++
	sample.record.State.ViewVersion++
	entry.version++
	entry.viewVersion++
	if got := writer.relativeMotionEntry(entry, &sample, page, step); got != entry {
		t.Fatal("step cap did not use the absolute fallback")
	}
	page.page.rows[0].steps = 0
	if got := writer.relativeMotionEntry(entry, &sample, page, step); got != entry {
		t.Fatal("an absolute predecessor was treated as replay history")
	}
}
