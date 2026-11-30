package authority

import (
	"bytes"
	"compress/flate"
	"io"
	"testing"
)

func BenchmarkExperimentalMotionPages(b *testing.B) {
	for _, shape := range []struct {
		name      string
		count     int
		clustered bool
	}{
		{"clustered-56", 56, true},
		{"scattered-64", 64, false},
		{"clustered-512", WideMotionPageWidth, true},
	} {
		page := experimentalMotionShape(shape.count, shape.clustered)
		b.Run(shape.name, func(b *testing.B) { benchmarkExperimentalMotionPage(b, page) })
	}
}

func benchmarkExperimentalMotionPage(b *testing.B, page compactMotionPage) {
	b.Helper()
	const width = WideMotionPageWidth
	encodeV3 := func(width int) ([]byte, error) {
		raw, _, err := page.encodeExperimentalMotionPage(width)
		return raw, err
	}
	for _, codec := range []struct {
		name   string
		encode func(int) ([]byte, error)
		decode func([]byte, int) (compactMotionPage, error)
	}{
		{"v2", page.encodeV2Width, decodeCompactMotionPageWidth},
		{"v3-or-v2", encodeV3, decodeExperimentalMotionPage},
	} {
		encoded, err := codec.encode(width)
		if err != nil {
			b.Fatal(err)
		}
		decoded, err := codec.decode(encoded, width)
		if err != nil {
			b.Fatal(err)
		}
		assertExperimentalMotionBits(b, page, decoded)
		b.Run(codec.name+"/encode", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(encoded)))
			for range b.N {
				value, err := codec.encode(width)
				if err != nil || len(value) != len(encoded) {
					b.Fatalf("page encode failed or changed length: %v", err)
				}
			}
			b.ReportMetric(float64(len(encoded)), "B/page")
		})
		b.Run(codec.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(encoded)))
			for range b.N {
				value, err := codec.decode(encoded, width)
				if err != nil || len(value.rows) != len(page.rows) {
					b.Fatalf("page decode failed or changed count: %v", err)
				}
			}
			b.ReportMetric(float64(len(encoded)), "B/page")
		})
	}
	benchmarkExperimentalFlatePage(b, page)
}

// Flate is a comparison payload with no format header or production decoder.
// The stream objects can be reused while every encoded value is detached.
func benchmarkExperimentalFlatePage(b *testing.B, page compactMotionPage) {
	b.Helper()
	const width = WideMotionPageWidth
	baseline, err := page.encodeV2Width(width)
	if err != nil {
		b.Fatal(err)
	}
	var buffer bytes.Buffer
	writer, err := flate.NewWriter(&buffer, flate.BestSpeed)
	if err != nil {
		b.Fatal(err)
	}
	encode := func(raw []byte) ([]byte, error) {
		buffer.Reset()
		writer.Reset(&buffer)
		if _, err := writer.Write(raw); err != nil {
			return nil, err
		}
		if err := writer.Close(); err != nil {
			return nil, err
		}
		return bytes.Clone(buffer.Bytes()), nil
	}
	encoded, err := encode(baseline)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("flate1-v2/encode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(encoded)))
		for range b.N {
			raw, err := page.encodeV2Width(width)
			if err != nil {
				b.Fatal(err)
			}
			value, err := encode(raw)
			if err != nil || len(value) != len(encoded) {
				b.Fatalf("deflate changed length or failed: %v", err)
			}
		}
		b.ReportMetric(float64(len(encoded)), "B/page")
	})
	b.Run("flate1-v2/decode", func(b *testing.B) {
		var src bytes.Reader
		src.Reset(encoded)
		reader := flate.NewReader(&src)
		defer reader.Close()
		reset := reader.(flate.Resetter)
		decode := func() (compactMotionPage, error) {
			src.Reset(encoded)
			if err := reset.Reset(&src, nil); err != nil {
				return compactMotionPage{}, err
			}
			value, err := io.ReadAll(io.LimitReader(reader, int64(len(baseline))+1))
			if err != nil {
				return compactMotionPage{}, err
			}
			return decodeCompactMotionPageWidth(value, width)
		}
		decoded, err := decode()
		if err != nil {
			b.Fatal(err)
		}
		assertExperimentalMotionBits(b, page, decoded)
		b.ReportAllocs()
		b.SetBytes(int64(len(encoded)))
		b.ResetTimer()
		for range b.N {
			value, err := decode()
			if err != nil || len(value.rows) != len(page.rows) {
				b.Fatalf("inflate changed row count or failed: %v", err)
			}
		}
		b.ReportMetric(float64(len(encoded)), "B/page")
	})
}
