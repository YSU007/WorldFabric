package authority

import "math/bits"

// NextPreMotionSpan returns the next half-open range of slots to classify
// starting at or after a nonnegative from. Equal endpoints mean exhaustion.
// Scalar slots omitted from a range are live, stationary, have no timers or
// migration, and belong to the sampled member and cell. Consume these ranges
// before replacing any such rows with the results of accepted writes.
func (w *WorkSnapshot) NextPreMotionSpan(from int) (start, end int) {
	count, cold := len(w.Records), w.coldSlots
	if len(cold) == 0 || from >= count {
		return min(from, count), count
	}
	word := from / 64
	eligible := ^cold[word] & (^uint64(0) << (from % 64))
	for eligible == 0 && word+1 < len(cold) {
		word++
		eligible = ^cold[word]
	}
	start = min(count, 64*word+bits.TrailingZeros64(eligible))
	if start == count {
		return count, count
	}
	excluded := cold[word] & (^uint64(0) << (start % 64))
	for excluded == 0 && word+1 < len(cold) {
		word++
		excluded = cold[word]
	}
	return start, min(count, 64*word+bits.TrailingZeros64(excluded))
}
