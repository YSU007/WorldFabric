package authority

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestExperimentalMotionV3LosslessAndSmaller(t *testing.T) {
	page := experimentalMotionShape(56, true)
	plain, err := page.encodeV2Width(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	packed, saved, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	if len(packed) >= len(plain) || saved != uint64(len(plain)-len(packed)) || binary.BigEndian.Uint32(packed) != experimentalMotionPageV3 {
		t.Fatalf("shared V3 columns did not shrink the page: V2=%d V3=%d", len(plain), len(packed))
	}
	wantModes := byte(motionV3Constant) | byte(motionV3Offset)<<2 | byte(motionV3Offset)<<4 | byte(motionV3Constant)<<6
	if packed[motionPageHeaderBytes] != wantModes || packed[motionPageHeaderBytes+1] == 0 || cap(packed) != len(packed) {
		t.Fatalf("the encoded page disagrees with its selected columns or exact size: metadata=%x len=%d cap=%d",
			packed[motionPageHeaderBytes:motionPageHeaderBytes+motionV3MetadataBytes], len(packed), cap(packed))
	}
	decoded, err := decodeExperimentalMotionPage(packed, WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, page, decoded)
	if _, err := decodeCompactMotionPageWidth(packed, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("the production decoder admitted the experimental format: %v", err)
	}
}

func TestExperimentalMotionV3FallbackAndBitwiseExtremes(t *testing.T) {
	page := experimentalMotionShape(1, true)
	for _, width := range []int{1, motionPageWidth, WideMotionPageWidth} {
		plain, err := page.encodeV2Width(width)
		if err != nil {
			t.Fatal(err)
		}
		selected, saved, err := page.encodeExperimentalMotionPage(width)
		if err != nil || saved != 0 || !slices.Equal(selected, plain) {
			t.Fatalf("non-smaller V3 did not return the original V2 bytes: %v", err)
		}
		decoded, err := decodeExperimentalMotionPage(selected, width)
		if err != nil {
			t.Fatal(err)
		}
		assertExperimentalMotionBits(t, page, decoded)
	}
	page = experimentalMotionShape(4, true)
	x := []float64{math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, -math.MaxFloat64}
	for i := range page.rows {
		row := &page.rows[i]
		row.id = foundation.EntityID(math.MaxUint64 - 3 + uint64(i))
		row.epoch = math.MaxUint64
		row.baseRevision = math.MaxInt64 - 3 + int64(i)
		row.version = foundation.Version(math.MaxUint64 - 3 + uint64(i))
		row.viewVersion = row.version - 3
		row.position = foundation.Vec2{X: x[i], Y: math.MaxFloat64}
	}
	packed, _, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	if binary.BigEndian.Uint32(packed) != experimentalMotionPageV3 || packed[motionPageHeaderBytes+1] != 8 {
		t.Fatal("expected no shared X bytes and an entirely shared Y")
	}
	decoded, err := decodeExperimentalMotionPage(packed, WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, page, decoded)
	wide := experimentalMotionShape(WideMotionPageWidth, true)
	packed, _, err = wide.encodeExperimentalMotionPage(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err = decodeExperimentalMotionPage(packed, WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, wide, decoded)
	if _, err := decodeExperimentalMotionPage(packed, motionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("the narrow format accepted a wide experimental page: %v", err)
	}
}

func TestExperimentalMotionV3RejectsValidV1(t *testing.T) {
	page := experimentalMotionShape(2, true)
	legacy, err := page.encode()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeCompactMotionPage(legacy)
	if err != nil {
		t.Fatalf("expected a valid V1 fixture: %v", err)
	}
	assertExperimentalMotionBits(t, page, decoded)
	for _, width := range []int{motionPageWidth, WideMotionPageWidth} {
		if _, err := decodeExperimentalMotionPage(legacy, width); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("V3 decoder admitted valid V1 with width %d: %v", width, err)
		}
	}
}

func TestExperimentalMotionV3RejectsMalformedFields(t *testing.T) {
	pl := experimentalMotionShape(2, true)
	good, _, err := pl.encodeExperimentalMotionPage(WideMotionPageWidth)
	if err != nil || binary.BigEndian.Uint32(good) != experimentalMotionPageV3 {
		t.Fatalf("bad wire test fixture: %v", err)
	}
	for i := range good {
		if _, err := decodeExperimentalMotionPage(good[:i], WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("accepted truncated value of length %d: %v", i, err)
		}
	}
	changeByte := func(index int, value byte) []byte {
		raw := slices.Clone(good)
		raw[index] = value
		return raw
	}
	header := func(fields byte, bases ...uint64) []byte {
		out := binary.BigEndian.AppendUint32(nil, experimentalMotionPageV3)
		out = binary.BigEndian.AppendUint32(out, 1)
		out = append(out, fields, 0)
		for _, base := range bases {
			out = binary.AppendUvarint(out, base)
		}
		return out
	}
	row := func(dst []byte, integers ...uint64) []byte {
		for _, value := range integers {
			dst = binary.AppendUvarint(dst, value)
		}
		return append(dst, make([]byte, motionPageV2FixedEntryBytes)...)
	}
	tests := map[string][]byte{
		"unknown format":        changeByte(3, 4),
		"column mode":           changeByte(motionPageHeaderBytes, 3),
		"coordinate width":      changeByte(motionPageHeaderBytes+1, 0x90),
		"zero rows":             changeByte(7, 0),
		"oversized row count":   changeByte(6, 3),
		"trailing bytes":        append(slices.Clone(good), 0),
		"zero epoch":            row(header(0), 1, 0, 1, 1, 0),
		"zero revision":         row(header(0), 1, 1, 0, 1, 0),
		"invalid gap":           row(header(0), 1, 1, 1, 1, 1),
		"signed revision limit": row(header(0), 1, 1, math.MaxInt64+1, 1, 0),
		"integer overflow":      row(header(byte(motionV3Offset), math.MaxUint64), 1, 1, 1, 1, 0),
		"noncanonical varint":   row(append(header(0), 0x81, 0x00), 1, 1, 1, 0),
		"noncanonical base":     row(append(header(byte(motionV3Constant)), 0x81, 0x00), 1, 1, 1, 0),
		"zero offset":           row(header(byte(motionV3Offset), 0), 1, 1, 1, 1, 0),
	}
	idOverflow := header(0)
	binary.BigEndian.PutUint32(idOverflow[4:], 2)
	idOverflow = row(idOverflow, math.MaxUint64, 1, 1, 1, 0)
	tests["ID overflow"] = row(idOverflow, 1, 1, 1, 1, 0)
	nonfinite := row(header(0), 1, 1, 1, 1, 0)
	binary.BigEndian.PutUint64(nonfinite[len(nonfinite)-16:], math.Float64bits(math.Inf(1)))
	tests["nonfinite coordinate"] = nonfinite
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeExperimentalMotionPage(raw, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("accepted an invalid experimental page: %v", err)
			}
		})
	}
	for _, width := range []int{-1, 0, 1, WideMotionPageWidth + 1} {
		if _, _, err := pl.encodeExperimentalMotionPage(width); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("accepted invalid encode width %d: %v", width, err)
		}
		if _, err := decodeExperimentalMotionPage(good, width); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("accepted invalid decode width %d: %v", width, err)
		}
	}
	pl.rows[1].id = pl.rows[0].id
	if _, _, err := pl.encodeExperimentalMotionPage(WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("accepted duplicate IDs: %v", err)
	}
}

func FuzzExperimentalMotionV3(f *testing.F) {
	for _, count := range []int{1, 9, 56} {
		page := experimentalMotionShape(count, true)
		encodeV3 := func(width int) ([]byte, error) {
			raw, _, err := page.encodeExperimentalMotionPage(width)
			return raw, err
		}
		for _, encode := range []func(int) ([]byte, error){page.encodeV2Width, encodeV3} {
			raw, err := encode(WideMotionPageWidth)
			if err != nil {
				f.Fatal(err)
			}
			f.Add(raw)
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		page, err := decodeExperimentalMotionPage(raw, WideMotionPageWidth)
		if err != nil {
			return
		}
		plain, err := page.encodeV2Width(WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		encoded, saved, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
		if err != nil || len(encoded) > len(plain) || saved != uint64(len(plain)-len(encoded)) {
			t.Fatalf("the encoder grew a valid page: V2=%d selected=%d %v", len(plain), len(encoded), err)
		}
		decoded, err := decodeExperimentalMotionPage(encoded, WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		assertExperimentalMotionBits(t, page, decoded)
	})
}

func assertExperimentalMotionBits(t testing.TB, want, got compactMotionPage) {
	t.Helper()
	if len(want.rows) != len(got.rows) {
		t.Fatalf("row count changed: got %d, want %d", len(got.rows), len(want.rows))
	}
	for i, expected := range want.rows {
		if got.rows[i] != expected || motionV3Coordinates(got.rows[i]) != motionV3Coordinates(expected) {
			t.Fatalf("row %d changed: got %+v, want %+v", i, got.rows[i], expected)
		}
	}
}

// experimentalMotionShape is synthetic and deterministic. Its clustered
// shape shares integer bases and nearby coordinates. The scattered shape
// spreads both fields while retaining random per-entity fence bytes.
func experimentalMotionShape(count int, clustered bool) compactMotionPage {
	prng := rand.New(rand.NewSource(42))
	page := compactMotionPage{rows: make([]compactMotionEntry, count)}
	const cohort = 24
	id := foundation.EntityID(cohort * WideMotionPageWidth)
	for i := range page.rows {
		id += foundation.EntityID(1 + prng.Intn(WideMotionPageWidth/count))
		row := &page.rows[i]
		row.id, row.epoch = id, 1
		row.baseRevision = 5_000_000 + prng.Int63n(100)
		row.version = foundation.Version(4500 + prng.Intn(100))
		row.viewVersion = row.version - 3
		row.position = foundation.Vec2{X: 1024 + 8*prng.Float64(), Y: 512 + 4*prng.Float64()}
		if !clustered {
			row.epoch += foundation.Epoch(prng.Intn(16))
			row.baseRevision = 1000 + prng.Int63n(5_000_000)
			row.version = foundation.Version(128 + prng.Intn(50_000))
			row.viewVersion = row.version - foundation.Version(prng.Intn(32))
			row.position = foundation.Vec2{X: 4096 * (prng.Float64() - 0.5), Y: 4096 * (prng.Float64() - 0.5)}
		}
		_, _ = prng.Read(row.fence[:])
	}
	return page
}
