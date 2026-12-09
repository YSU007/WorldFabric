package standard

import (
	"strconv"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

const timerHistoryLimit = 128

type timerResult struct {
	at     time.Time
	result world.EventResult
}

type timerEvents struct {
	queue   chan timerResult
	history []v1.Event // protected by Runner.mu
	dropped atomic.Uint64
}

type ScenarioEvents struct {
	Events  []v1.Event `json:"events"`
	Dropped uint64     `json:"dropped,string"`
}

func (events *timerEvents) collect(tick world.TickResult) error {
	if len(tick.Events) == 0 {
		return nil
	}
	stamp := time.Now().UTC()
	for _, result := range tick.Events {
		select {
		case events.queue <- timerResult{at: stamp, result: result}:
		default:
			events.dropped.Add(1)
		}
	}
	return nil
}

func (r *Runner) Events(instance string) (ScenarioEvents, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, err := r.findLocked(instance)
	if err != nil {
		return ScenarioEvents{}, err
	}
	if s.timers == nil {
		return ScenarioEvents{}, v1.ErrUnsupported
	}
	for pending := len(s.timers.queue); pending > 0; pending-- {
		e := <-s.timers.queue
		kind := "timer.fired"
		class := v1.EventClassLifecycle
		payload := map[string]string{
			"simTimeNs": strconv.FormatInt(int64(e.result.At), 10),
			"timerId":   strconv.FormatUint(uint64(e.result.ID), 10),
		}
		if e.result.Err != nil {
			kind = "timer.failed"
			class = v1.EventClassDiagnostic
			payload["error"] = e.result.Err.Error()
		}
		// EventIDs are allocated when scheduling, while delivery is ordered
		// by deadline. The stream sequence follows actual delivery.
		s.timerSequence++
		event := v1.Event{
			SchemaVersion: v1.Version, ID: s.InstanceID + ":timer:" + payload["timerId"], Type: kind, EventOrigin: v1.NativeRuntimeEvent, EventClass: class, InstanceID: s.InstanceID,
			WorldID: foundation.WorldID(s.Definition.ID), SpaceID: s.space.ID(), SourceID: s.InstanceID, SourceGeneration: s.InstanceID,
			Sequence: s.timerSequence, Timestamp: e.at, EntityID: e.result.Target, Payload: payload,
		}
		if len(s.timers.history) == timerHistoryLimit {
			copy(s.timers.history, s.timers.history[1:])
			s.timers.history = s.timers.history[:timerHistoryLimit-1]
		}
		s.timers.history = append(s.timers.history, event)
	}
	return ScenarioEvents{Events: append([]v1.Event{}, s.timers.history...), Dropped: s.timers.dropped.Load()}, nil
}
