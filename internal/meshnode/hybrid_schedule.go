package meshnode

import "time"

type tickDeadlines struct {
	motion time.Time
	events time.Time
}

type hybridCadence struct {
	pending        tickDeadlines
	motionInterval time.Duration
	eventInterval  time.Duration
}

// newHybridCadence anchors both positive intervals to the same start time.
func newHybridCadence(start time.Time, motion, events time.Duration) hybridCadence {
	return hybridCadence{
		pending:        tickDeadlines{motion: start.Add(motion), events: start.Add(events)},
		motionInterval: motion,
		eventInterval:  events,
	}
}

func (c *hybridCadence) next() time.Time {
	if c.pending.events.Before(c.pending.motion) {
		return c.pending.events
	}
	return c.pending.motion
}

func (c *hybridCadence) take(now time.Time) tickDeadlines {
	return tickDeadlines{
		motion: takeDeadline(&c.pending.motion, now, c.motionInterval),
		events: takeDeadline(&c.pending.events, now, c.eventInterval),
	}
}

// takeDeadline reports the oldest pending deadline for lag measurement and
// skips missed slots while keeping the next deadline on the original phase.
func takeDeadline(pending *time.Time, now time.Time, interval time.Duration) time.Time {
	scheduled := *pending
	if now.Before(scheduled) {
		return time.Time{}
	}
	*pending = now.Add(interval - now.Sub(scheduled)%interval)
	return scheduled
}
