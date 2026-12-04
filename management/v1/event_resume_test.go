package v1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWatchEventsNeverRedeliversConsumedSequence(t *testing.T) {
	generation := "0123456789abcdef0123456789abcdef"
	sample := time.Now()
	page := EventPage{SourceID: "west", CollectedAt: sample, Next: EventCursor{Generation: generation, Sequence: 7},
		Events: []Event{{SchemaVersion: Version, EventOrigin: NativeRuntimeEvent, Type: "entity.created",
			WorldID: "world", SpaceID: "space", SourceID: "west", SourceGeneration: generation,
			ID: generation + ":7", Sequence: 7, EntityID: 1, Timestamp: sample}}}
	testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", eventStreamMediaType)
		for range 2 {
			if err := json.NewEncoder(w).Encode(page); err != nil {
				t.Error(err)
			}
		}
	}))
	defer testServer.Close()
	client, err := NewClient(testServer.URL, testServer.Client())
	if err != nil {
		t.Fatal(err)
	}
	received := 0
	run, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	err = client.WatchEvents(run, EventQuery{World: "world", Space: "space", Worker: "west",
		Type: "entity.created", Entity: 1}, func(EventPage) error {
		received++
		return nil
	})
	if !errors.Is(err, ErrUnavailable) || received != 1 {
		t.Fatalf("replayed page reached the client callback: delivered=%d err=%v", received, err)
	}
}

func TestNativeEventCursorAcceptsAnnouncedResets(t *testing.T) {
	sample := time.Now()
	query := EventQuery{World: "world", Space: "space", Worker: "west",
		After: EventCursor{Generation: "0123456789abcdef0123456789abcdef", Sequence: 42, Dropped: 3}}
	ahead := EventPage{SourceID: "west", CollectedAt: sample, Gap: []string{"cursor_ahead"},
		Next: EventCursor{Generation: query.After.Generation, Sequence: 7, Dropped: 3}}
	restarted := EventPage{SourceID: "west", CollectedAt: sample, Gap: []string{"generation_changed"},
		Next: EventCursor{Generation: "fedcba9876543210fedcba9876543210", Sequence: 7}}
	for _, page := range []EventPage{ahead, restarted} {
		if !validEventPage(page, query) {
			t.Fatalf("documented cursor reset rejected: %+v", page)
		}
		page.Gap = nil
		if validEventPage(page, query) {
			t.Fatalf("silently accepted a cursor reset: %+v", page)
		}
	}
}

func TestNativeEventPageAcceptsSecondaryCellFromEarlierV1Responses(t *testing.T) {
	generation := "0123456789abcdef0123456789abcdef"
	page := EventPage{SourceID: "west", CollectedAt: time.Now(),
		Next: EventCursor{Generation: generation, Sequence: 7},
		Events: []Event{{SchemaVersion: Version, EventOrigin: NativeRuntimeEvent, Type: "authority.handoff.stage",
			WorldID: "world", SpaceID: "space", SourceID: "west", SourceGeneration: generation,
			ID: generation + ":7", Sequence: 7, CellID: "west", Payload: map[string]any{"targetCell": "east"}}}}
	query := EventQuery{World: "world", Space: "space", Worker: "west", Cell: "east"}
	if !validEventPage(page, query) {
		t.Fatal("target filter rejected the original v1 format")
	}
	query.Cell = "unrelated"
	if validEventPage(page, query) {
		t.Fatal("unrelated Cell matched the event")
	}
}
