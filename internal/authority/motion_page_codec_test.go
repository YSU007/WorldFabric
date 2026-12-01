package authority

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestCompactMotionPageV1Encoding(t *testing.T) {
	row := compactMotionEntry{
		id: 1, epoch: 3, baseRevision: 20, fence: [16]byte{0x99, 0x1a, 0x50},
		position: foundation.Vec2{X: 1.25, Y: -2}, version: 17, viewVersion: 10,
	}
	var page compactMotionPage
	for id := motionPageWidth; id > 0; id-- {
		row.id = foundation.EntityID(id)
		page.put(row)
	}
	row.id, row.version, row.viewVersion = 2, 18, 11
	page.put(row)
	if found, ok := page.lookup(2); !ok || found != row {
		t.Fatalf("replacement = %+v, present = %t", found, ok)
	}
	if _, ok := page.lookup(129); ok {
		t.Fatal("lookup returned an entry outside the page")
	}
	raw, err := page.encode()
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 8+motionPageWidth*72 || binary.BigEndian.Uint32(raw) != 1 ||
		binary.BigEndian.Uint32(raw[4:]) != motionPageWidth || binary.BigEndian.Uint64(raw[8:]) != 1 {
		t.Fatalf("unexpected v1 binary layout, %d bytes and header %x", len(raw), raw[:min(16, len(raw))])
	}
	decoded, err := decodeCompactMotionPage(raw)
	if err != nil || !reflect.DeepEqual(page, decoded) {
		t.Fatalf("decode full page = %v", err)
	}
	again, err := decoded.encode()
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatalf("re-encoding changed the page: %v", err)
	}
	row.id = motionPageWidth + 1
	page.put(row)
	if _, err := page.encode(); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("oversized page encoding = %v", err)
	}
}

func TestMotionPageGroupBoundaries(t *testing.T) {
	legacy := motionPageStore{pageWidth: motionPageWidth}
	for id, want := range map[foundation.EntityID]uint64{
		1: 0, 128: 0, 129: 1, 256: 1, 257: 2, math.MaxUint64: 1<<57 - 1,
	} {
		if got := legacy.pageGroup(id); got != want {
			t.Fatalf("motionPageGroup(%d) = %d, want %d", id, got, want)
		}
	}
	wide := motionPageStore{pageWidth: WideMotionPageWidth}
	for id, want := range map[foundation.EntityID]uint64{
		1: 0, 129: 0, 512: 0, 513: 1, 1024: 1, 1025: 2, math.MaxUint64: 1<<55 - 1,
	} {
		if got := wide.pageGroup(id); got != want {
			t.Fatalf("wide page group(%d) = %d, want %d", id, got, want)
		}
	}
}

func TestCompactMotionPageRejectsMalformedRows(t *testing.T) {
	row := compactMotionEntry{
		id: 1, epoch: 1, baseRevision: 1, position: foundation.Vec2{X: 1}, version: 2, viewVersion: 1,
	}
	second := row
	second.id = 2
	valid, err := (compactMotionPage{rows: []compactMotionEntry{row, second}}).encode()
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"no page": nil, "short header": valid[:7], "short row": valid[:len(valid)-1],
		"trailing bytes": append(bytes.Clone(valid), 0),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeCompactMotionPage(raw); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("decode = %v", err)
			}
		})
	}
	for _, test := range []struct {
		name string
		edit func([]byte)
	}{
		{"unsupported version", func(raw []byte) { binary.BigEndian.PutUint32(raw, 99) }},
		{"zero width", func(raw []byte) { binary.BigEndian.PutUint32(raw[4:], 0) }},
		{"oversized width", func(raw []byte) { binary.BigEndian.PutUint32(raw[4:], 129) }},
		{"zero ID", func(raw []byte) { binary.BigEndian.PutUint64(raw[8:], 0) }},
		{"duplicate ID", func(raw []byte) { binary.BigEndian.PutUint64(raw[80:], 1) }},
		{"out of order ID", func(raw []byte) { binary.BigEndian.PutUint64(raw[8:], 3) }},
		{"zero epoch", func(raw []byte) { binary.BigEndian.PutUint64(raw[16:], 0) }},
		{"zero base revision", func(raw []byte) { binary.BigEndian.PutUint64(raw[24:], 0) }},
		{"negative base revision", func(raw []byte) { binary.BigEndian.PutUint64(raw[24:], 1<<63) }},
		{"infinite x", func(raw []byte) { binary.BigEndian.PutUint64(raw[48:], math.Float64bits(math.Inf(1))) }},
		{"NaN y", func(raw []byte) { binary.BigEndian.PutUint64(raw[56:], math.Float64bits(math.NaN())) }},
		{"view exceeds state version", func(raw []byte) { binary.BigEndian.PutUint64(raw[72:], 3) }},
		{"zero view version", func(raw []byte) { binary.BigEndian.PutUint64(raw[72:], 0) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw := bytes.Clone(valid)
			test.edit(raw)
			if _, err := decodeCompactMotionPage(raw); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("decode = %v", err)
			}
		})
	}
	zeroEpoch := row
	zeroEpoch.epoch = 0
	for name, rows := range map[string][]compactMotionEntry{
		"empty": nil, "duplicate": {row, row}, "out of order": {second, row}, "invalid": {zeroEpoch},
	} {
		t.Run("encode "+name, func(t *testing.T) {
			if _, err := (compactMotionPage{rows: rows}).encode(); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("encode = %v", err)
			}
		})
	}
}

func compactMotionTestRecord() Record {
	return Record{
		Authority: mesh.Authority{Entity: 17, Epoch: 3, Node: "one", Cell: "west", Incarnation: "one-1"},
		Fencing:   "0123456789abcdef0123456789abcdef",
		Revision:  27,
		State: entity.Snapshot{
			ID: 17, Version: 19, ViewVersion: 12,
			Spec: entity.Spec{
				Kind: "mover", Position: foundation.Vec2{X: 2, Y: 5}, Velocity: foundation.Vec2{X: 4, Y: 1},
				Components: map[string]entity.Component{"private": {Data: []byte("retained")}},
			},
		},
		Timers:    []Timer{{ID: "retained", At: time.Unix(100, 0), Command: entity.Command{Target: 17, Kind: entity.SetVelocity}}},
		Migration: &Migration{Stage: Forwarding},
	}
}

func compactMotionTestMove(t *testing.T, base Record, x float64) Record {
	t.Helper()
	result := base
	if err := result.State.ApplyKinematics(entity.Command{
		Target: base.State.ID, Kind: entity.Move, Vector: foundation.Vec2{X: x, Y: 5},
	}); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestMergeCompactMotionKeepsPhysicalBaseAcrossSteps(t *testing.T) {
	base := compactMotionTestRecord()
	first := compactMotionTestMove(t, base, 3)
	entry, err := compactEntry(base, first, base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	logical, err := mergeCompactMotion(base, entry, 29)
	first.Revision = 29
	if err != nil || !reflect.DeepEqual(logical, first) {
		t.Fatalf("first overlay = %+v, %v", logical, err)
	}
	next := compactMotionTestMove(t, logical, 4)
	entry, err = compactEntry(logical, next, base.Revision)
	if err != nil || entry.baseRevision != base.Revision {
		t.Fatalf("next overlay entry = %+v, %v", entry, err)
	}
	var page compactMotionPage
	page.put(entry)
	raw, err := page.encode()
	if err != nil {
		t.Fatal(err)
	}
	page, err = decodeCompactMotionPage(raw)
	if err != nil {
		t.Fatal(err)
	}
	entry, found := page.lookup(base.State.ID)
	if !found {
		t.Fatal("encoded page lost the moving entity")
	}
	current, err := mergeCompactMotion(base, entry, 31)
	next.Revision = 31
	if err != nil || !reflect.DeepEqual(current, next) {
		t.Fatalf("durable overlay = %+v, %v", current, err)
	}
}

func TestMergeCompactMotionDiscardsDisplacedEntries(t *testing.T) {
	base := compactMotionTestRecord()
	entry, err := compactEntry(base, compactMotionTestMove(t, base, 3), base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	newer := base
	newer.Revision = 30
	newer.Authority.Epoch++
	newer.Authority.Node = "two"
	newer.Fencing = "fedcba9876543210fedcba9876543210"
	newer.Deleted = true
	newer.State.Velocity = foundation.Vec2{}
	// A later page write for a neighbor can retain the earlier displaced entry.
	for _, pageRevision := range []int64{29, 35} {
		got, err := mergeCompactMotion(newer, entry, pageRevision)
		if err != nil || !reflect.DeepEqual(got, newer) {
			t.Fatalf("page revision %d changed newer physical base: %+v, %v", pageRevision, got, err)
		}
	}
}

func TestMergeCompactMotionRejectsUnprovedOverlay(t *testing.T) {
	base := compactMotionTestRecord()
	entry, err := compactEntry(base, compactMotionTestMove(t, base, 3), base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func(*Record, *compactMotionEntry, *int64)
		want error
	}{
		{"entity", func(_ *Record, e *compactMotionEntry, _ *int64) { e.id++ }, ErrFenced},
		{"epoch", func(_ *Record, e *compactMotionEntry, _ *int64) { e.epoch++ }, ErrFenced},
		{"fence", func(_ *Record, e *compactMotionEntry, _ *int64) { e.fence[0] ^= 1 }, ErrFenced},
		{"physical base too old", func(r *Record, _ *compactMotionEntry, _ *int64) { r.Revision-- }, ErrMotionRecord},
		{"page revision too old", func(r *Record, _ *compactMotionEntry, p *int64) { *p = r.Revision }, ErrMotionRecord},
		{"deleted", func(r *Record, _ *compactMotionEntry, _ *int64) { r.Deleted = true }, ErrMotionRecord},
		{"migrating", func(r *Record, _ *compactMotionEntry, _ *int64) { r.Migration = &Migration{Stage: Frozen} }, ErrMotionRecord},
		{"invalid migration stage", func(r *Record, _ *compactMotionEntry, _ *int64) { r.Migration = &Migration{} }, ErrMotionRecord},
		{"velocity zero", func(r *Record, _ *compactMotionEntry, _ *int64) { r.State.Velocity = foundation.Vec2{} }, ErrMotionRecord},
		{"velocity nonfinite", func(r *Record, _ *compactMotionEntry, _ *int64) { r.State.Velocity.X = math.Inf(1) }, ErrMotionRecord},
		{"snapshot entity", func(r *Record, _ *compactMotionEntry, _ *int64) { r.State.ID++ }, ErrMotionRecord},
		{"version not advanced", func(_ *Record, e *compactMotionEntry, _ *int64) { e.version--; e.viewVersion-- }, ErrMotionRecord},
		{"version increments differ", func(_ *Record, e *compactMotionEntry, _ *int64) { e.version++ }, ErrMotionRecord},
	} {
		t.Run(test.name, func(t *testing.T) {
			state, row, revision := base, entry, int64(29)
			test.edit(&state, &row, &revision)
			if _, err := mergeCompactMotion(state, row, revision); !errors.Is(err, test.want) {
				t.Fatalf("merge = %v, want %v", err, test.want)
			}
		})
	}
}

func TestCompactMotionEntryRejectsInvalidTransition(t *testing.T) {
	base := compactMotionTestRecord()
	result := compactMotionTestMove(t, base, 3)
	for _, test := range []struct {
		name string
		edit func(*Record, *Record, *int64)
		want error
	}{
		{"future physical revision", func(_ *Record, _ *Record, r *int64) { (*r)++ }, ErrMotionRecord},
		{"changed authority", func(_ *Record, r *Record, _ *int64) { r.Authority.Node = "two" }, ErrFenced},
		{"changed fence", func(_ *Record, r *Record, _ *int64) { r.Fencing += "ff" }, ErrFenced},
		{"oversized fence", func(b *Record, r *Record, _ *int64) { b.Fencing = strings.Repeat("7a", 100); r.Fencing = b.Fencing }, ErrFenced},
		{"nonhex fence", func(b *Record, r *Record, _ *int64) { b.Fencing = strings.Repeat("gh", 16); r.Fencing = b.Fencing }, ErrFenced},
		{"stopped velocity", func(_ *Record, r *Record, _ *int64) { r.State.Velocity = foundation.Vec2{} }, ErrMotionRecord},
		{"changed velocity", func(_ *Record, r *Record, _ *int64) { r.State.Velocity.X++ }, ErrMotionRecord},
		{"nonfinite position", func(_ *Record, r *Record, _ *int64) { r.State.Position.Y = math.NaN() }, ErrMotionRecord},
	} {
		t.Run(test.name, func(t *testing.T) {
			current, next, revision := base, result, base.Revision
			test.edit(&current, &next, &revision)
			if _, err := compactEntry(current, next, revision); !errors.Is(err, test.want) {
				t.Fatalf("prepare = %v, want %v", err, test.want)
			}
		})
	}
}
