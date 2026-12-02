package authority

import (
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestPreMotionCandidatesAcrossColdSlotBoundaries(t *testing.T) {
	const count = 130
	for _, tc := range []struct {
		name string
		mask []uint64
		want []int
	}{
		{name: "unmasked"},
		{name: "all cold", mask: []uint64{^uint64(0), ^uint64(0), 3}},
		{name: "mixed", mask: []uint64{^(uint64(1) | uint64(1)<<63), ^(uint64(1) | uint64(1)<<3), 2},
			want: []int{0, 63, 64, 67, 128}},
		{name: "crossing", mask: []uint64{^uint64(0) >> 1, 0, 2},
			want: intsInRange(63, 129)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := WorkSnapshot{Records: make([]Record, count), coldSlots: tc.mask}
			want := tc.want
			if tc.mask == nil {
				for i := range count {
					want = append(want, i)
				}
			}
			var got []int
			for start, end := w.NextPreMotionSpan(0); start < end; start, end = w.NextPreMotionSpan(end) {
				got = append(got, intsInRange(start, end)...)
			}
			start, end := w.NextPreMotionSpan(count)
			if !slices.Equal(got, want) || start != count || end != count {
				t.Fatalf("candidate slots = %v, want %v", got, want)
			}
		})
	}
}

func intsInRange(start, end int) []int {
	out := make([]int, end-start)
	for i := range out {
		out[i] = start + i
	}
	return out
}

func BenchmarkPreMotionCandidates125k(b *testing.B) {
	const count, moving = 125_000, 1_250
	w := WorkSnapshot{Records: make([]Record, count), coldSlots: make([]uint64, (count+63)/64)}
	var expected foundation.EntityID
	for i := range w.Records {
		id := foundation.EntityID(i + 1)
		w.Records[i].Authority.Entity = id
		if i%(count/moving) == 0 {
			w.Records[i].State.Velocity.X = 1
			expected += id
		} else {
			w.coldSlots[i/64] |= 1 << (i % 64)
		}
	}
	for _, name := range []string{"dense", "cold_mask", "unmasked"} {
		b.Run(name, func(b *testing.B) {
			sample := w
			if name == "unmasked" {
				sample.coldSlots = nil
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var got foundation.EntityID
				if name == "dense" {
					for i := range sample.Records {
						row := &sample.Records[i]
						if row.State.Velocity.X != 0 {
							got += row.Authority.Entity
						}
					}
				} else {
					for start, end := sample.NextPreMotionSpan(0); start < end; start, end = sample.NextPreMotionSpan(end) {
						span := sample.Records[start:end]
						for i := range span {
							row := &span[i]
							if row.State.Velocity.X != 0 {
								got += row.Authority.Entity
							}
						}
					}
				}
				if got != expected {
					b.Fatalf("candidate sum = %d, want %d", got, expected)
				}
			}
		})
	}
}
