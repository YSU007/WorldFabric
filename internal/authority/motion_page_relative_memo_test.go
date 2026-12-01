package authority

import (
	"errors"
	"math"
	"sync"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func relativeMemoAnchor() Record {
	base := compactMotionTestRecord()
	base.Migration, base.Timers = nil, nil
	base.State.Position = foundation.Vec2{X: 2.41, Y: math.Copysign(0, -1)}
	base.State.Velocity = foundation.Vec2{X: 1.37, Y: math.Copysign(0, -1)}
	return base
}

func relativeMemoRow(t testing.TB, base Record, steps uint8) compactMotionEntry {
	t.Helper()
	next := base
	next.State.Version += foundation.Version(steps)
	next.State.ViewVersion += foundation.Version(steps)
	entry, err := compactEntry(base, next, base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	entry.steps, entry.position = steps, foundation.Vec2{}
	return entry
}

func relativeMemoPage(base Record, entry compactMotionEntry) motionPageValue {
	return motionPageValue{
		check: authoritykv.Check{Revision: base.Revision + int64(entry.steps)},
		page:  compactMotionPage{rows: []compactMotionEntry{entry}},
	}
}

func relativeMemoCompare(t *testing.T, store, baseline *motionPageStore, base Record, steps uint8) {
	t.Helper()
	page := relativeMemoPage(base, relativeMemoRow(t, base, steps))
	got, err := store.applyPage(base, page)
	want, wantErr := baseline.applyPage(base, page)
	if err != nil || wantErr != nil || exactVectorBits(got.State.Position) != exactVectorBits(want.State.Position) ||
		got.State.Version != want.State.Version || got.State.ViewVersion != want.State.ViewVersion ||
		got.Revision != want.Revision || got.Fencing != want.Fencing || got.Authority != want.Authority {
		t.Errorf("replay step %d: memo=%+v (%v) raw=%+v (%v)", steps, got.State, err, want.State, wantErr)
	}
}

func TestRelativeMotionMemoUsesExactForwardPrefix(t *testing.T) {
	base := relativeMemoAnchor()
	store := &motionPageStore{}
	store.enableRelativePages("memo/", topologyBounds)
	baseline := &motionPageStore{relativeBounds: &topologyBounds}
	for _, steps := range []uint8{8, 14, 5, 14, 15} {
		relativeMemoCompare(t, store, baseline, base, steps)
	}
	want := relativeMotionMemoStats{rows: 5, hits: 3, iterations: 8 + (14 - 8) + 5 + (14 - 14) + (15 - 14)}
	if got := store.relativeReplay.stats(); got != want {
		t.Fatalf("relative read stats = %+v, want %+v", got, want)
	}
}

func TestRelativeMotionMemoIsolatesExactBaseProof(t *testing.T) {
	initial := relativeMemoAnchor()
	for _, test := range []struct {
		name string
		edit func(*Record)
	}{
		{"slot collision", func(r *Record) { r.Authority.Entity += relativeMotionMemoSlots; r.State.ID = r.Authority.Entity }},
		{"revision", func(r *Record) { r.Revision++ }},
		{"epoch", func(r *Record) { r.Authority.Epoch++ }},
		{"fence", func(r *Record) { r.Fencing = "1123456789abcdef0123456789abcdef" }},
		{"body version", func(r *Record) { r.State.Version++ }},
		{"view version", func(r *Record) { r.State.ViewVersion++ }},
		{"restored origin with same revision", func(r *Record) { r.State.Position.X++ }},
		{"restored velocity with same revision", func(r *Record) { r.State.Velocity.X++ }},
		{"origin signed zero", func(r *Record) { r.State.Position.Y = 0 }},
		{"velocity signed zero", func(r *Record) { r.State.Velocity.Y = 0 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &motionPageStore{}
			store.enableRelativePages("memo/", topologyBounds)
			baseline := &motionPageStore{relativeBounds: &topologyBounds}
			relativeMemoCompare(t, store, baseline, initial, 8)
			changed := initial
			test.edit(&changed)
			relativeMemoCompare(t, store, baseline, changed, 9)
			relativeMemoCompare(t, store, baseline, initial, 10)
			// All three rows contend for the same slot. A full-key miss
			// recomputes from the origin, including after revision reuse.
			want := relativeMotionMemoStats{rows: 3, iterations: 8 + 9 + 10}
			if got := store.relativeReplay.stats(); got != want {
				t.Fatalf("different proof shared a prefix: %+v, want %+v", got, want)
			}
		})
	}
}

func TestRelativeMotionMemoStillChecksAuthorityAndStop(t *testing.T) {
	base := relativeMemoAnchor()
	base.State.Position.X, base.State.Velocity.X = .075, -1
	store := &motionPageStore{}
	store.enableRelativePages("memo/", topologyBounds)
	baseline := &motionPageStore{relativeBounds: &topologyBounds}
	relativeMemoCompare(t, store, baseline, base, 1)

	page := relativeMemoPage(base, relativeMemoRow(t, base, 2))
	if _, err := store.applyPage(base, page); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("cached prefix stepped past the world edge: %v", err)
	}
	fenced := relativeMemoPage(base, relativeMemoRow(t, base, 1))
	fenced.page.rows[0].fence[0] ^= 1
	if _, err := store.applyPage(base, fenced); !errors.Is(err, ErrFenced) {
		t.Fatalf("cached prefix bypassed the fence check: %v", err)
	}
	timed := base
	timed.Timers = []Timer{{ID: "due"}}
	timedPage := relativeMemoPage(base, relativeMemoRow(t, base, 1))
	if _, err := store.applyPage(timed, timedPage); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("cached prefix bypassed the canonical timer check: %v", err)
	}

	relativeMemoCompare(t, store, baseline, base, 1)
	want := relativeMotionMemoStats{rows: 2, hits: 1, iterations: 1}
	if got := store.relativeReplay.stats(); got != want {
		t.Fatalf("invalid attempts changed a valid prefix: %+v, want %+v", got, want)
	}
}

func TestRelativeMotionMemoConcurrentAndHistoricalReads(t *testing.T) {
	store := &motionPageStore{}
	store.enableRelativePages("memo/", topologyBounds)
	baseline := &motionPageStore{relativeBounds: &topologyBounds}
	var group sync.WaitGroup
	for i := range 64 {
		group.Add(1)
		go func() {
			defer group.Done()
			base := relativeMemoAnchor()
			// Two anchors collide in every used shard.
			base.Authority.Entity += foundation.EntityID(i%8 + (i/8%2)*relativeMotionMemoSlots)
			base.State.ID = base.Authority.Entity
			for _, step := range []uint8{40, 2, 45, 44, 90} {
				relativeMemoCompare(t, store, baseline, base, step)
			}
			_ = store.relativeReplay.stats()
		}()
	}
	group.Wait()
	if got := store.relativeReplay.stats().rows; got != 64*5 {
		t.Fatalf("concurrent resolved rows = %d, want %d", got, 64*5)
	}
}
