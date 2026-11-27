package simulation

import (
	"errors"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestQueueDeadlineOrderAndCapacity(t *testing.T) {
	q, err := NewQueue[string](3)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := q.Add(20, "first")
	cancel, _ := q.Add(10, "cancel")
	second, _ := q.Add(20, "second")
	if _, err := q.Add(15, "full"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("capacity: %v", err)
	}
	if !q.Cancel(cancel) || q.Cancel(cancel) {
		t.Fatal("cancel should remove exactly one event")
	}
	earlier, _ := q.Add(15, "earlier")
	if _, ok := q.PopDue(14); ok {
		t.Fatal("event popped before deadline")
	}
	for _, want := range []EventID{earlier, first, second} {
		got, ok := q.PopDue(20)
		if !ok || got.ID != want {
			t.Fatalf("event = %v, expected id %d", got, want)
		}
	}
	if _, ok := q.PopDue(20); ok {
		t.Fatal("unexpected event")
	}
}

func BenchmarkQueueScheduleAndPop(b *testing.B) {
	const burst = 256
	q, _ := NewQueue[int](burst)
	b.ReportAllocs()
	for i := range b.N {
		at := foundation.SimTime(i+1) * burst
		for j := range burst {
			if _, err := q.Add(at-foundation.SimTime(j), j); err != nil {
				b.Fatal(err)
			}
		}
		for j := burst - 1; j >= 0; j-- {
			event, ok := q.PopDue(at)
			if !ok || event.Value != j {
				b.Fatal(event)
			}
		}
	}
}
