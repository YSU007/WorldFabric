package authority

import (
	"strconv"
	"testing"
)

func BenchmarkReplayMotionV5(b *testing.B) {
	const width = WideMotionPageWidth
	for _, tc := range []struct {
		name      string
		rows      int
		clustered bool
	}{
		{"clustered-56", 56, true},
		{"scattered-64", 64, false},
		{"clustered-512", width, true},
	} {
		absolute := experimentalMotionShape(tc.rows, tc.clustered)
		for _, percent := range []int{0, 25, 50, 75, 100} {
			page := replayMotionShape(absolute, tc.rows*percent/100)
			encode, decode := page.encodeRelativeMotionPage, decodeRelativeMotionPage
			if percent == 0 {
				encode, decode = page.encodeExperimentalMotionPage, decodeExperimentalMotionPage
			}
			raw, _, err := encode(width)
			if err != nil {
				b.Fatal(err)
			}
			name := tc.name + "/relative-" + strconv.Itoa(percent)
			b.Run(name+"/encode", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, _, err := encode(width); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(raw)), "B/page")
			})
			b.Run(name+"/decode", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, err := decode(raw, width); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(raw)), "B/page")
			})
		}
	}
}
