package meshnode

import "time"

// Preserve at most this many aged deadlines in addition to the latest due one.
const maxWorkerTickCatchupRetained = 2

type fixedTickSchedule struct {
	next     time.Time
	interval time.Duration
}

func newFixedTickSchedule(start time.Time, interval time.Duration) fixedTickSchedule {
	return fixedTickSchedule{next: start.Add(interval), interval: interval}
}

// take consumes one real execution slot on the original Tick phase. Any
// excess backlog is discarded oldest first. A missed slot never becomes a
// longer movement step or a synthetic successful Tick.
func (s *fixedTickSchedule) take(now time.Time) (scheduled time.Time, retained bool, skipped uint64) {
	if now.Before(s.next) {
		return time.Time{}, false, 0
	}
	older := now.Sub(s.next) / s.interval
	skip := max(0, older-maxWorkerTickCatchupRetained)
	scheduled = s.next.Add(skip * s.interval)
	s.next = scheduled.Add(s.interval)
	return scheduled, older != 0, uint64(skip)
}
