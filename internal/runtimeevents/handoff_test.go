package runtimeevents

import (
	"sync"
	"testing"
)

func TestJournalEvictionResumeAndFiltering(t *testing.T) {
	var journal Journal
	for i := 0; i < Capacity+5; i++ {
		event := Event{Entity: 2, MigrationID: "second"}
		if i%2 == 0 {
			event.Entity, event.MigrationID, event.Cell = 1, "first", "west"
			event.SourceCell, event.TargetCell = "west", "east"
		}
		journal.Publish(event)
	}
	filter := Filter{Entity: 1, MigrationID: "first", Cell: "east"}
	first := journal.Read(Cursor{Sequence: 2}, 3, filter)
	if !first.Expired || first.Overwritten != 5 || !first.More || len(first.Events) != 3 ||
		first.Events[0].Sequence != 7 || first.Next.Sequence != 11 {
		t.Fatalf("unexpected initial page: %+v", first)
	}
	resumed := journal.Read(first.Next, 1, filter)
	if resumed.Expired || len(resumed.Events) != 1 || resumed.Events[0].Sequence != 13 {
		t.Fatalf("resume did not skip filtered entries: %+v", resumed)
	}
	empty := journal.Read(resumed.Next, MaxPage, Filter{OperationID: "absent"})
	if empty.More || len(empty.Events) != 0 || empty.Next.Sequence != Capacity+5 {
		t.Fatalf("cursor did not advance through filtered entries: %+v", empty)
	}
	ahead := journal.Read(Cursor{Sequence: Capacity + 20}, 1, Filter{})
	if !ahead.Ahead || len(ahead.Events) != 1 || ahead.Events[0].Sequence != 6 {
		t.Fatalf("invalid cursor did not reset to retained history: %+v", ahead)
	}
}

func TestPublisherDoesNotWaitForReader(t *testing.T) {
	var journal Journal
	journal.slots[0].mu.Lock()
	journal.Publish(Event{})
	journal.slots[0].mu.Unlock()
	first := journal.Read(Cursor{}, MaxPage, Filter{})
	if !first.Dropped || first.Next.Dropped != 1 || len(first.Events) != 0 {
		t.Fatalf("contention loss not detected: %+v", first)
	}
	journal.Publish(Event{Entity: 1})
	resumed := journal.Read(first.Next, MaxPage, Filter{})
	if resumed.Dropped || len(resumed.Events) != 1 || resumed.Next.Sequence != 2 {
		t.Fatalf("resume after loss = %+v", resumed)
	}
}

func TestPublishPreservesEventsWhileQueriesScanTheCurrentWindow(t *testing.T) {
	var journal Journal
	journal.Publish(Event{Entity: 1})
	journal.slots[0].mu.Lock()
	journal.Publish(Event{Entity: 2})
	journal.slots[0].mu.Unlock()
	ready := make(chan struct{}, 4)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range cap(ready) {
		readers.Add(1)
		go func() {
			defer readers.Done()
			journal.Read(Cursor{}, MaxPage, Filter{})
			ready <- struct{}{}
			for {
				select {
				case <-stop:
					return
				default:
					journal.Read(Cursor{}, MaxPage, Filter{Entity: 2})
				}
			}
		}()
	}
	for range cap(ready) {
		<-ready
	}
	for sequence := 3; sequence <= Capacity; sequence++ {
		journal.Publish(Event{Entity: 2})
	}
	close(stop)
	readers.Wait()
	var cursor Cursor
	var witnessed uint64
	for {
		page := journal.Read(cursor, MaxPage, Filter{})
		if page.Ahead || page.Dropped || page.Expired || page.Overwritten != 0 {
			t.Fatalf("query lost events even though the publisher never reused a slot: %+v", page)
		}
		for _, event := range page.Events {
			witnessed++
			if event.Sequence != witnessed {
				t.Fatalf("event sequence %d followed %d", event.Sequence, witnessed-1)
			}
		}
		if !page.More {
			break
		}
		cursor = page.Next
	}
	if witnessed != Capacity {
		t.Fatalf("captured %d events, expected %d", witnessed, Capacity)
	}
}

func TestJournalWaitsToResumeAnEarlierReservedSequence(t *testing.T) {
	var journal Journal
	first := journal.tail.Add(1)
	journal.Publish(Event{Entity: 2})
	pending := journal.Read(Cursor{}, MaxPage, Filter{})
	if pending.More || pending.Dropped || pending.Expired || len(pending.Events) != 0 || pending.Next.Sequence != 0 {
		t.Fatalf("reading a pending event advanced the cursor or reported loss: %+v", pending)
	}
	journal.publishReserved(first, Event{Entity: 1})
	delivered := journal.Read(pending.Next, MaxPage, Filter{})
	if delivered.Dropped || delivered.Expired || len(delivered.Events) != 2 ||
		delivered.Events[0].Entity != 1 || delivered.Events[1].Entity != 2 {
		t.Fatalf("earlier reservation was not resumed in source order: %+v", delivered)
	}
}

func TestConcurrentJournalWritersDoNotLoseDistinctSlots(t *testing.T) {
	var journal Journal
	start := make(chan struct{})
	var writers sync.WaitGroup
	for range 8 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			<-start
			for range Capacity / 8 {
				journal.Publish(Event{Entity: 1})
			}
		}()
	}
	close(start)
	writers.Wait()
	cursor := Cursor{}
	for cursor.Sequence < Capacity {
		page := journal.Read(cursor, MaxPage, Filter{})
		if page.Dropped || page.Expired || page.Next.Sequence <= cursor.Sequence ||
			uint64(len(page.Events)) != page.Next.Sequence-cursor.Sequence {
			t.Fatalf("concurrent publication lost a distinct slot after %d: %+v", cursor.Sequence, page)
		}
		cursor = page.Next
	}
}
