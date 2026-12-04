package runtimeevents

import "testing"

func BenchmarkJournalPublish(b *testing.B) {
	journal := new(Journal)
	event := Event{Type: EntityChanged, Entity: 1, Actor: "one", Epoch: 1}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		journal.Publish(event)
	}
}

func BenchmarkJournalFilteredRead(b *testing.B) {
	journal := new(Journal)
	for range Capacity {
		journal.Publish(Event{Type: EntityChanged, Entity: 1, Actor: "one", Epoch: 1})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out := journal.Read(Cursor{}, MaxPage, Filter{Entity: 2})
		if out.Next.Sequence != Capacity || len(out.Events) != 0 {
			b.Fatalf("unexpected full-ring scan: %+v", out)
		}
	}
}
