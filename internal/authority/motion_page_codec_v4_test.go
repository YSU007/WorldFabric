package authority

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"
)

func TestPackedMotionV4BitsAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		count     int
		clustered bool
	}{
		{"clustered-56", 56, true},
		{"scattered-64", 64, false},
		{"clustered-512", 512, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := experimentalMotionShape(tc.count, tc.clustered)
			plain, err := page.encodeV2Width(WideMotionPageWidth)
			if err != nil {
				t.Fatal(err)
			}
			before, _, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
			if err != nil {
				t.Fatal(err)
			}
			after, saved, incremental, err := page.encodeMotionPageColumns(WideMotionPageWidth, true)
			if err != nil || binary.BigEndian.Uint32(after) != motionPagePackedV4 || cap(after) != len(after) ||
				saved != uint64(len(plain)-len(after)) || incremental != uint64(len(before)-len(after)) || incremental == 0 {
				t.Fatalf("invalid V4 encoding: before=%d after=%d saved=%d incremental=%d err=%v", len(before), len(after), saved, incremental, err)
			}
			t.Logf("previous=%d packed=%d incremental=%d", len(before), len(after), incremental)
			for _, raw := range [][]byte{plain, before, after} {
				decoded, err := decodeMotionPageColumns(raw, WideMotionPageWidth, true)
				if err != nil {
					t.Fatal(err)
				}
				assertExperimentalMotionBits(t, page, decoded)
			}
			if _, err := decodeExperimentalMotionPage(after, WideMotionPageWidth); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("old V3 reader admitted V4: %v", err)
			}
		})
	}

	constant := experimentalMotionShape(8, true)
	for i := range constant.rows {
		constant.rows[i].baseRevision = 42
		constant.rows[i].version, constant.rows[i].viewVersion = 8, 5
	}
	v3, _, err := constant.encodeExperimentalMotionPage(WideMotionPageWidth)
	if err != nil || binary.BigEndian.Uint32(v3) != experimentalMotionPageV3 {
		t.Fatalf("expected a page with V3 constant columns: %v", err)
	}
	unchanged, _, incremental, err := constant.encodeMotionPageColumns(WideMotionPageWidth, true)
	if err != nil || incremental != 0 || !slices.Equal(v3, unchanged) {
		t.Fatalf("constant columns did not keep the V3 bytes: %v", err)
	}

	page := experimentalMotionShape(1, true)
	plain, err := page.encodeV2Width(WideMotionPageWidth)
	if err != nil {
		t.Fatal(err)
	}
	after, saved, incremental, err := page.encodeMotionPageColumns(WideMotionPageWidth, true)
	if err != nil || saved != 0 || incremental != 0 || !slices.Equal(plain, after) {
		t.Fatalf("narrow page did not keep the V2 bytes: %v", err)
	}
	legacy, err := page.encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeMotionPageColumns(legacy, WideMotionPageWidth, true); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("V4 reader admitted V1: %v", err)
	}
}

func TestPackedMotionV4PreservesFloat64Bits(t *testing.T) {
	page := experimentalMotionShape(128, false)
	coordinates := []float64{0, math.Copysign(0, -1), math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64}
	for i := range page.rows {
		page.rows[i].position.X = coordinates[i%len(coordinates)]
		page.rows[i].position.Y = coordinates[len(coordinates)-1-i%len(coordinates)]
	}
	raw, _, _, err := page.encodeMotionPageColumns(WideMotionPageWidth, true)
	if err != nil || binary.BigEndian.Uint32(raw) != motionPagePackedV4 {
		t.Fatalf("extremal value fixture did not pack: %v", err)
	}
	decoded, err := decodeMotionPageColumns(raw, WideMotionPageWidth, true)
	if err != nil {
		t.Fatal(err)
	}
	assertExperimentalMotionBits(t, page, decoded)
}

func TestPackedMotionV4RejectsMalformedFields(t *testing.T) {
	// A single packed epoch. The other integer columns and coordinates
	// remain inline. Its one value leaves three zero padding bits.
	header := binary.BigEndian.AppendUint32(nil, motionPagePackedV4)
	header = binary.BigEndian.AppendUint32(header, 1)
	header = append(header, byte(motionV4Packed), 0)
	row := append([]byte{1, 1, 2, 0}, make([]byte, motionPageV2FixedEntryBytes)...)
	packet := func(base uint64, width, stream byte) []byte {
		raw := binary.AppendUvarint(slices.Clone(header), base)
		raw = append(raw, width, stream)
		return append(raw, row...)
	}
	valid := packet(1, 5, 0)
	if _, err := decodeMotionPageColumns(valid, WideMotionPageWidth, true); err != nil {
		t.Fatalf("valid V4 fixture: %v", err)
	}
	for i := range valid {
		if _, err := decodeMotionPageColumns(valid[:i], WideMotionPageWidth, true); !errors.Is(err, ErrMotionRecord) {
			t.Fatalf("accepted truncated value at byte %d: %v", i, err)
		}
	}
	invalid := map[string][]byte{
		"zero width":       packet(1, 0, 0),
		"oversized width":  packet(1, maxMotionPackedColumnBits+1, 0),
		"nonzero padding":  packet(1, 5, 0xe0),
		"base overflow":    packet(math.MaxUint64, 1, 1),
		"zero epoch":       packet(0, 5, 0),
		"trailing byte":    append(slices.Clone(valid), 0),
		"no packed column": append(append(slices.Clone(header[:motionPageHeaderBytes]), 0, 0, 1), row...),
	}
	for name, raw := range invalid {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeMotionPageColumns(raw, WideMotionPageWidth, true); !errors.Is(err, ErrMotionRecord) {
				t.Fatalf("accepted malformed V4 page: %v", err)
			}
		})
	}
}

func TestPackedMotionV4WordBoundaries(t *testing.T) {
	for width := 1; width <= maxMotionPackedColumnBits; width++ {
		for _, count := range []int{1, 7, 8, 9, 31, 32, 33, WideMotionPageWidth} {
			byteCount := motionPackedBytes(count, width)
			actual, reference := make([]byte, byteCount), make([]byte, byteCount)
			values := make([]uint64, count)
			writer := motionPackedColumn{width: width, remaining: actual}
			mask := uint64(1)<<width - 1
			for i := range values {
				values[i] = (uint64(i+1)*0x8c53 ^ uint64(i>>2)) & mask
				writer.write(values[i])
				for bit := 0; bit < width; bit++ {
					offset := i*width + bit
					reference[offset/8] |= byte(values[i]>>bit&1) << (offset % 8)
				}
			}
			writer.finish()
			if !slices.Equal(actual, reference) {
				t.Fatalf("width %d count %d encoded different bits", width, count)
			}
			reader := motionPackedColumn{width: width, remaining: actual}
			for i, value := range values {
				if got := reader.read(); got != value {
					t.Fatalf("width %d count %d row %d changed: got=%d want=%d", width, count, i, got, value)
				}
			}
		}
	}
}

func FuzzPackedMotionV4(f *testing.F) {
	for _, count := range []int{1, 9, 56, 512} {
		page := experimentalMotionShape(count, true)
		prior, _, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
		if err != nil {
			f.Fatal(err)
		}
		packed, _, _, err := page.encodeMotionPageColumns(WideMotionPageWidth, true)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(prior)
		if !slices.Equal(prior, packed) {
			f.Add(packed)
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		page, err := decodeMotionPageColumns(raw, WideMotionPageWidth, true)
		if err != nil {
			return
		}
		before, _, err := page.encodeExperimentalMotionPage(WideMotionPageWidth)
		if err != nil {
			t.Fatal(err)
		}
		after, _, incremental, err := page.encodeMotionPageColumns(WideMotionPageWidth, true)
		if err != nil || len(after) > len(before) || incremental != uint64(len(before)-len(after)) {
			t.Fatalf("packed version grew a valid page: before=%d after=%d incremental=%d err=%v", len(before), len(after), incremental, err)
		}
		decoded, err := decodeMotionPageColumns(after, WideMotionPageWidth, true)
		if err != nil {
			t.Fatal(err)
		}
		assertExperimentalMotionBits(t, page, decoded)
	})
}

func BenchmarkPackedMotionV4(b *testing.B) {
	for _, tc := range []struct {
		name      string
		count     int
		clustered bool
	}{
		{"clustered-56", 56, true},
		{"scattered-64", 64, false},
		{"clustered-512", 512, true},
	} {
		page := experimentalMotionShape(tc.count, tc.clustered)
		for _, variant := range []struct {
			name   string
			packed bool
		}{
			{"v3", false},
			{"v4", true},
		} {
			prefix := tc.name + "/" + variant.name
			raw, _, _, err := page.encodeMotionPageColumns(WideMotionPageWidth, variant.packed)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(prefix+"/encode", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, _, _, err := page.encodeMotionPageColumns(WideMotionPageWidth, variant.packed); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(raw)), "B/page")
			})
			b.Run(prefix+"/decode", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, err := decodeMotionPageColumns(raw, WideMotionPageWidth, variant.packed); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(raw)), "B/page")
			})
		}
	}
}
