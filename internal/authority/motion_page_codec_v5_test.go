package authority

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func replayMotionShape(page compactMotionPage, relative int) compactMotionPage {
	mixed := compactMotionPage{rows: slices.Clone(page.rows)}
	for i := range relative {
		row := &mixed.rows[i]
		row.steps = uint8(i%maxReplayMotionSteps + 1)
		row.position = foundation.Vec2{}
	}
	return mixed
}

func TestReplayMotionV5MixedRowsAndCarryForward(t *testing.T) {
	page := replayMotionShape(experimentalMotionShape(16, true), 9)
	page.rows[0].steps = maxReplayMotionSteps
	page.rows[12].position = foundation.Vec2{X: math.Copysign(0, -1), Y: math.SmallestNonzeroFloat64}
	page.rows[13].position = foundation.Vec2{X: -math.MaxFloat64, Y: math.MaxFloat64}
	raw, _, err := page.encodeRelativeMotionPage(WideMotionPageWidth)
	if err != nil || binary.BigEndian.Uint32(raw) != motionPageReplayV5 || cap(raw) != len(raw) {
		t.Fatalf("expected an exact-sized V5 page: len=%d cap=%d err=%v", len(raw), cap(raw), err)
	}
	decoded, err := decodeRelativeMotionPage(raw, WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, page, decoded)
	for _, read := range []func([]byte, int) (compactMotionPage, error){
		decodeExperimentalMotionPage, decodeCompactMotionPageWidth,
	} {
		if _, err := read(raw, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("previous reader admitted V5: %v", err)
		}
	}
	if _, err := page.encode(); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("V1 writer lost replay information: %v", err)
	}
	if _, err := page.encodeV2Width(WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("V2 writer lost replay information: %v", err)
	}
	if _, _, err := page.encodeExperimentalMotionPage(WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("V3 writer lost replay information: %v", err)
	}

	// Rewriting one sibling need not resolve or move any relative row.
	next := decoded.rows[13]
	next.position.X = 3
	decoded.put(next)
	page.rows[13] = next
	rewritten, _, err := decoded.encodeRelativeMotionPage(WideMotionPageWidth)
	if err != nil || binary.BigEndian.Uint32(rewritten) != motionPageReplayV5 {
		t.Fatalf("sibling update changed the page family: %v", err)
	}
	after, err := decodeRelativeMotionPage(rewritten, WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, page, after)
}

func TestReplayMotionV5FallbackAndWireWidth(t *testing.T) {
	for _, count := range []int{1, 8, WideMotionPageWidth} {
		page := experimentalMotionShape(count, true)
		absolute, absoluteSaved, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		unchanged, saved, err := page.encodeRelativeMotionPage(WideMotionPageWidth)
		if err != nil || saved != absoluteSaved || !slices.Equal(absolute, unchanged) {
			t.Fatalf("all-absolute page changed the persisted bytes: %v", err)
		}
		decoded, err := decodeRelativeMotionPage(unchanged, WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		assertExperimentalMotionBits(t, page, decoded)

		allRelative := replayMotionShape(page, count)
		raw, _, err := allRelative.encodeRelativeMotionPage(WideMotionPageWidth)
		if err != nil || binary.BigEndian.Uint32(raw) != motionPageReplayV5 || raw[motionPageHeaderBytes+1] != 0 {
			t.Fatalf("all-relative page emitted coordinate prefixes: %v", err)
		}
		decoded, err = decodeRelativeMotionPage(raw, WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		assertExperimentalMotionBits(t, allRelative, decoded)
		if count > motionPageWidth {
			if _, err := decodeRelativeMotionPage(raw, motionPageWidth); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("narrow page accepted a wide payload: %v", err)
			}
		}
	}

	legacy := experimentalMotionShape(8, true)
	raw, err := legacy.encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeRelativeMotionPage(raw, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("V5 reader accepted valid V1 bytes: %v", err)
	}
}

func TestReplayMotionV5RetainsRelativeRowEvenWhenLarger(t *testing.T) {
	page := compactMotionPage{rows: make([]compactMotionEntry, WideMotionPageWidth)}
	for i := range page.rows {
		low := uint64(i % 2)
		row := &page.rows[i]
		row.id, row.epoch = foundation.EntityID(i+1), foundation.Epoch(low+1)
		row.baseRevision, row.version, row.viewVersion = int64(low+1), foundation.Version(low+3), 3
		row.position = foundation.Vec2{X: float64(-1 + 2*int(low)), Y: float64(-1 + 2*int(low))}
	}
	prior, _, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	mixed := replayMotionShape(page, 1)
	raw, saved, err := mixed.encodeRelativeMotionPage(WideMotionPageWidth)
	if err != nil || binary.BigEndian.Uint32(raw) != motionPageReplayV5 || len(raw) <= len(prior) || saved != 0 {
		t.Fatalf("V5 must retain the relative row even on expansion: prior=%d v5=%d err=%v", len(prior), len(raw), err)
	}
	result, err := decodeRelativeMotionPage(raw, WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, mixed, result)
}

func TestReplayMotionV5RejectsNoncanonicalRows(t *testing.T) {
	base := replayMotionShape(experimentalMotionShape(2, true), 1)
	for name, change := range map[string]func(*compactMotionEntry){
		"oversized steps": func(row *compactMotionEntry) { row.steps = maxReplayMotionSteps + 1 },
		"negative zero":   func(row *compactMotionEntry) { row.position.X = math.Copysign(0, -1) },
		"nonzero":         func(row *compactMotionEntry) { row.position.Y = math.SmallestNonzeroFloat64 },
		"negative epoch":  func(row *compactMotionEntry) { row.epoch = 0 },
		"invalid base":    func(row *compactMotionEntry) { row.baseRevision = -1 },
		"invalid view":    func(row *compactMotionEntry) { row.viewVersion = row.version + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			page := compactMotionPage{rows: slices.Clone(base.rows)}
			change(&page.rows[0])
			if _, _, err := page.encodeRelativeMotionPage(WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("encoder admitted invalid replay row: %v", err)
			}
		})
	}
}

func TestReplayMotionV5RejectsMalformedBytes(t *testing.T) {
	// A single relative row with all four integer columns inline.
	header := binary.BigEndian.AppendUint32(nil, motionPageReplayV5)
	header = binary.BigEndian.AppendUint32(header, 1)
	header = append(header, 0, 0)
	bitmapOffset := len(header)
	raw := append(slices.Clone(header), 1, 1, 1, 1, 3, 0)
	raw = append(raw, make([]byte, motionV3FenceBytes)...)
	raw = append(raw, maxReplayMotionSteps)
	if page, err := decodeRelativeMotionPage(raw, WideMotionPageWidth); err != nil || page.rows[0].steps != maxReplayMotionSteps {
		t.Fatalf("hand-coded relative fixture did not round trip: %v", err)
	}
	for i := range raw {
		if _, err := decodeRelativeMotionPage(raw[:i], WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("accepted truncation at byte %d: %v", i, err)
		}
	}
	replace := func(index int, value byte) []byte {
		out := slices.Clone(raw)
		out[index] = value
		return out
	}
	prefix := slices.Clone(header)
	prefix[len(prefix)-1] = 0x10
	prefix = append(prefix, 0)
	bad := map[string][]byte{
		"zero bitmap":                replace(bitmapOffset, 0),
		"nonzero bitmap padding":     replace(bitmapOffset, 0x81),
		"invalid integer mode":       replace(motionPageHeaderBytes, 3),
		"invalid coordinate width":   replace(motionPageHeaderBytes+1, 9),
		"all-relative prefix":        append(prefix, raw[bitmapOffset:]...),
		"duplicate ID":               replace(bitmapOffset+1, 0),
		"zero epoch":                 replace(bitmapOffset+2, 0),
		"zero revision":              replace(bitmapOffset+3, 0),
		"view underflow":             replace(bitmapOffset+5, 3),
		"zero steps":                 replace(len(raw)-1, 0),
		"oversized steps":            replace(len(raw)-1, maxReplayMotionSteps+1),
		"trailing position or steps": append(slices.Clone(raw), 0),
	}
	for name, malformed := range bad {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeRelativeMotionPage(malformed, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("decoder admitted malformed bytes: %v", err)
			}
		})
	}
}

func FuzzReplayMotionV5(f *testing.F) {
	for _, count := range []int{1, 8, 9, 64, WideMotionPageWidth} {
		absolute := experimentalMotionShape(count, true)
		for _, relative := range []int{0, (count + 1) / 2, count} {
			page := replayMotionShape(absolute, relative)
			raw, _, err := page.encodeRelativeMotionPage(WideMotionPageWidth)
			if err != nil {
				f.Fatal(err)
			}
			f.Add(raw)
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		page, err := decodeRelativeMotionPage(raw, WideMotionPageWidth)
		if err != nil {
			return
		}
		reencoded, _, err := page.encodeRelativeMotionPage(WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := decodeRelativeMotionPage(reencoded, WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		assertExperimentalMotionBits(t, page, decoded)
	})
}
