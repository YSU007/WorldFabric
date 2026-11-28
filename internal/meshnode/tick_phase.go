package meshnode

import (
	"math/bits"
	"time"
)

func firstTickPhaseDeadline(now time.Time, interval, phase time.Duration) time.Time {
	// Reduce the signed Unix seconds before multiplying. Using the full
	// product also works when the current time has no int64 UnixNano value.
	seconds := now.Unix() % int64(interval)
	if seconds < 0 {
		seconds += int64(interval)
	}
	width := uint64(interval)
	high, low := bits.Mul64(uint64(seconds), uint64(time.Second))
	_, remainder := bits.Div64(high, low, width)
	position := time.Duration((remainder + uint64(now.Nanosecond())) % width)
	wait := phase - position
	if wait <= 0 {
		wait += interval
	}
	// Add preserves a monotonic reading from the original wall-clock sample.
	return now.Add(wait)
}
