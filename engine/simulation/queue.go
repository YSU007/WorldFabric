// Package simulation implements logical-time scheduling.
package simulation

import (
	"container/heap"
	"errors"
	"math"

	"distributed_world_engine/engine/foundation"
)

type EventID uint64

var (
	ErrCapacity  = errors.New("invalid event queue capacity")
	ErrQueueFull = errors.New("event queue full")
	ErrDeadline  = errors.New("invalid logical deadline")
	ErrExhausted = errors.New("event ID exhausted")
)

type Event[T any] struct {
	ID    EventID
	At    foundation.SimTime
	Value T
}

type scheduled[T any] struct {
	event Event[T]
	index int
}

// Queue orders equal deadlines by insertion order. Its owner serializes calls.
type Queue[T any] struct {
	items    eventHeap[T]
	byID     map[EventID]*scheduled[T]
	limit    int
	sequence EventID
}

func NewQueue[T any](limit int) (*Queue[T], error) {
	if limit <= 0 {
		return nil, ErrCapacity
	}
	return &Queue[T]{limit: limit, byID: make(map[EventID]*scheduled[T])}, nil
}

func (q *Queue[T]) Add(at foundation.SimTime, value T) (EventID, error) {
	if at <= 0 {
		return 0, ErrDeadline
	}
	if len(q.items) >= q.limit {
		return 0, ErrQueueFull
	}
	if q.sequence == math.MaxUint64 {
		return 0, ErrExhausted
	}
	q.sequence++
	item := &scheduled[T]{event: Event[T]{ID: q.sequence, At: at, Value: value}}
	heap.Push(&q.items, item)
	q.byID[q.sequence] = item
	return q.sequence, nil
}

func (q *Queue[T]) Cancel(id EventID) bool {
	item, exists := q.byID[id]
	if !exists {
		return false
	}
	heap.Remove(&q.items, item.index)
	delete(q.byID, id)
	return true
}

func (q *Queue[T]) PopDue(now foundation.SimTime) (Event[T], bool) {
	if len(q.items) == 0 || q.items[0].event.At > now {
		return Event[T]{}, false
	}
	item := heap.Pop(&q.items).(*scheduled[T])
	delete(q.byID, item.event.ID)
	return item.event, true
}

type eventHeap[T any] []*scheduled[T]

func (h eventHeap[T]) Len() int { return len(h) }
func (h eventHeap[T]) Less(i, j int) bool {
	a, b := h[i].event, h[j].event
	return a.At < b.At || (a.At == b.At && a.ID < b.ID)
}
func (h eventHeap[T]) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *eventHeap[T]) Push(value any) {
	item := value.(*scheduled[T])
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *eventHeap[T]) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return item
}
