package authority

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestWideCompactMotionPageRejectsIncompatibleWidthAndWire(t *testing.T) {
	page := compactMotionPage{rows: make([]compactMotionEntry, WideMotionPageWidth)}
	for i := range page.rows {
		page.rows[i] = compactMotionEntry{
			id: foundation.EntityID(i + 1), epoch: 1, baseRevision: 1, version: 2, viewVersion: 2,
		}
	}
	raw, err := page.encodeV2Width(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeCompactMotionPageWidth(raw, WideMotionPageWidth)
	if err != nil || !reflect.DeepEqual(decoded, page) {
		t.Fatalf("wide page did not round trip: %v", err)
	}
	if _, err := decodeCompactMotionPage(raw); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("legacy decoding admitted a wide page: %v", err)
	}
	if _, err := (compactMotionPage{rows: append(page.rows, compactMotionEntry{})}).encodeV2Width(WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("wide encoding admitted a larger page: %v", err)
	}
	v1, err := (compactMotionPage{rows: page.rows[:1]}).encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeCompactMotionPageWidth(v1, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("wide decoding admitted V1: %v", err)
	}
}

func TestCompactMotionPageV2IsLossless(t *testing.T) {
	large := compactMotionEntry{
		id: math.MaxUint64, epoch: math.MaxUint64, baseRevision: math.MaxInt64,
		fence: [16]byte{0x01, 0xff, 0x13, 0x26, 0x40, 0x55, 0x6b, 0x7c, 0x81, 0x92, 0xa7, 0xbe, 0xcf, 0xd0, 0xec, 0xfa},
		position: foundation.Vec2{
			X: math.Float64frombits(1 << 63),
			Y: math.Float64frombits(0xffefffffffffffff),
		},
		version: math.MaxUint64, viewVersion: 1,
	}
	first := large
	first.id = 1 << 63
	first.viewVersion = first.version
	first.position.Y = math.SmallestNonzeroFloat64
	for _, rows := range [][]compactMotionEntry{{large}, {first, large}} {
		page := compactMotionPage{rows: rows}
		rawV1, err := page.encode()
		if err != nil || binary.BigEndian.Uint32(rawV1) != motionPageVersion {
			t.Fatalf("V1 default encode = %x, %v", rawV1, err)
		}
		rawV2, err := page.encodeV2()
		if err != nil || binary.BigEndian.Uint32(rawV2) != motionPageVersionV2 {
			t.Fatalf("V2 encode = %x, %v", rawV2, err)
		}
		if len(rows) == 1 && len(rawV2) != motionPageHeaderBytes+motionPageV2MaxEntryBytes {
			t.Fatalf("maximum V2 page row has %d bytes", len(rawV2)-motionPageHeaderBytes)
		}
		for _, raw := range [][]byte{rawV1, rawV2} {
			decoded, err := decodeCompactMotionPage(raw)
			if err != nil {
				t.Fatalf("decode version %d: %v", binary.BigEndian.Uint32(raw), err)
			}
			wantV1, err := decoded.encode()
			if err != nil || !bytes.Equal(wantV1, rawV1) {
				t.Fatalf("V1 bytes changed after round trip: %v", err)
			}
			wantV2, err := decoded.encodeV2()
			if err != nil || !bytes.Equal(wantV2, rawV2) {
				t.Fatalf("V2 bytes changed after round trip: %v", err)
			}
		}
	}
}

func TestCompactMotionPageV2PageSize(t *testing.T) {
	page := compactMotionPage{rows: make([]compactMotionEntry, motionPageWidth)}
	for i := range page.rows {
		page.rows[i] = compactMotionEntry{
			id: foundation.EntityID(987654 + i), epoch: 300, baseRevision: int64(1234567 + i),
			fence:    [16]byte{0xde, 0x2b, 0x49, 0x9c, 0x41, 0x57, 0xa1, 0x75, 0x80, 0xf2, 0x19, 0x3e, 0x10, 0x39, 0xc7, 0xb3},
			position: foundation.Vec2{X: float64(i) / 3, Y: float64(i) / 7},
			version:  foundation.Version(45000 + i), viewVersion: foundation.Version(44998 + i),
		}
	}
	rawV1, err := page.encode()
	if err != nil {
		t.Fatal(err)
	}
	rawV2, err := page.encodeV2()
	if err != nil {
		t.Fatal(err)
	}
	const wantV1Bytes = 9224
	const wantV2Bytes = 5386
	if len(rawV1) != wantV1Bytes || len(rawV2) != wantV2Bytes {
		t.Fatalf("page sizes V1=%d and V2=%d, want %d and %d", len(rawV1), len(rawV2), wantV1Bytes, wantV2Bytes)
	}
	decoded, err := decodeCompactMotionPage(rawV2)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := decoded.encode()
	if err != nil || !bytes.Equal(rawV1, reencoded) {
		t.Fatalf("V1 bytes changed after V2 round trip: %v", err)
	}
}

func TestCompactMotionPageV2RejectsMalformedRows(t *testing.T) {
	entry := compactMotionEntry{
		id: 42, epoch: 3, baseRevision: 7, position: foundation.Vec2{X: 1}, version: 5, viewVersion: 3,
	}
	next := entry
	next.id++
	valid, err := (compactMotionPage{rows: []compactMotionEntry{entry, next}}).encodeV2()
	if err != nil {
		t.Fatal(err)
	}
	for n := range valid {
		if _, err := decodeCompactMotionPage(valid[:n]); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("decode after truncation at byte %d = %v", n, err)
		}
	}
	makeRaw := func(firstID []byte, epoch, base, version, gap uint64) []byte {
		raw := append(bytes.Clone(valid[:motionPageHeaderBytes]), firstID...)
		for _, field := range []uint64{epoch, base, version, gap} {
			raw = binary.AppendUvarint(raw, field)
		}
		raw = append(raw, valid[motionPageHeaderBytes+5:]...)
		return raw
	}
	rawZeroWidth, rawHugeWidth := bytes.Clone(valid), bytes.Clone(valid)
	binary.BigEndian.PutUint32(rawZeroWidth[4:], 0)
	binary.BigEndian.PutUint32(rawHugeWidth[4:], motionPageWidth+1)
	rawDuplicate := bytes.Clone(valid)
	rawDuplicate[motionPageHeaderBytes+motionPageV2MinEntryBytes] = 0
	rawNaN := bytes.Clone(valid)
	binary.BigEndian.PutUint64(rawNaN[motionPageHeaderBytes+5+16:], math.Float64bits(math.NaN()))
	rawInf := bytes.Clone(valid)
	binary.BigEndian.PutUint64(rawInf[motionPageHeaderBytes+5+24:], math.Float64bits(math.Inf(1)))
	for name, raw := range map[string][]byte{
		"trailing garbage": append(bytes.Clone(valid), 0),
		"overlong payload": append(bytes.Clone(valid), make([]byte, motionPageV2MaxEntryBytes*2)...),
		"zero width":       rawZeroWidth, "oversized width": rawHugeWidth,
		"zero first id": makeRaw([]byte{0}, 3, 7, 5, 2), "duplicate id": rawDuplicate,
		"noncanonical uvarint": makeRaw([]byte{0xaa, 0}, 3, 7, 5, 2),
		"uvarint overflow":     makeRaw([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2}, 3, 7, 5, 2),
		"id overflow":          makeRaw(binary.AppendUvarint(nil, math.MaxUint64), 3, 7, 5, 2),
		"zero epoch":           makeRaw([]byte{42}, 0, 7, 5, 2),
		"zero revision":        makeRaw([]byte{42}, 3, 0, 5, 2),
		"revision overflow":    makeRaw([]byte{42}, 3, math.MaxInt64+1, 5, 2),
		"zero state":           makeRaw([]byte{42}, 3, 7, 0, 0),
		"zero view":            makeRaw([]byte{42}, 3, 7, 5, 5),
		"view underflow":       makeRaw([]byte{42}, 3, 7, 5, 6),
		"NaN coordinate":       rawNaN, "infinite coordinate": rawInf,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeCompactMotionPage(raw); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("decode = %v", err)
			}
		})
	}
	invalid := entry
	invalid.viewVersion = invalid.version + 1
	for name, rows := range map[string][]compactMotionEntry{
		"empty": nil, "oversize": make([]compactMotionEntry, motionPageWidth+1),
		"duplicate": {entry, entry}, "out of order": {next, entry}, "invalid": {invalid},
	} {
		t.Run("encode "+name, func(t *testing.T) {
			if _, err := (compactMotionPage{rows: rows}).encodeV2(); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("encode = %v", err)
			}
		})
	}
}
