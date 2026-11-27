package meshnode

import "sync"

// Limit the extra peer calls running alongside the regular Tick job pool.
// Once both slots are busy, later jobs publish inline without queueing.
const parallelHandoffActivations = 2

type tickHandoffActivations struct {
	slots   chan struct{}
	pending sync.WaitGroup
}

// publish schedules only the notification. Durable ownership has already
// changed. All notification attempts join before the source Tick publishes.
func (a *tickHandoffActivations) publish(send func()) {
	select {
	case a.slots <- struct{}{}:
		a.pending.Add(1)
		go func() {
			defer a.pending.Done()
			defer func() { <-a.slots }()
			send()
		}()
	default:
		send()
	}
}
