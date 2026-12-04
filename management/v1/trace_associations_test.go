package v1

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"
)

type traceAssociationFixture struct {
	Backend
	page EventPage
}

func (f traceAssociationFixture) Events(_ context.Context, _ EventQuery) (EventPage, error) {
	return f.page, nil
}

func TestTraceAssociationPagePreservesSourceCursorAndRejectsMismatchedEvents(t *testing.T) {
	now := time.Now()
	const traceID = "0123456789abcdef0123456789abcdef"
	const generation = "fedcba9876543210fedcba9876543210"
	event := Event{SchemaVersion: Version, EventOrigin: NativeRuntimeEvent, WorldID: "world", SpaceID: "space",
		SourceID: "west", SourceGeneration: generation, Type: "command.committed", CommandID: "input",
		TraceID: traceID, Sequence: 8, Timestamp: now}
	repeated := event
	repeated.Sequence = 9
	page := EventPage{SourceID: "west", CollectedAt: now, Next: EventCursor{Generation: generation, Sequence: 9, Dropped: 2},
		Events: []Event{event, repeated}, Gap: []string{"capture_incomplete"}, Overwritten: 1, More: true}
	server := httptest.NewServer(Handler(traceAssociationFixture{page: page}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	query := EventQuery{World: "world", Space: "space", Worker: "west", CommandID: "input", Limit: 2,
		After: EventCursor{Generation: generation, Sequence: 7, Dropped: 1}}
	got, err := client.TraceAssociations(context.Background(), query)
	if err != nil || got.Next != page.Next || got.SourceID != page.SourceID || got.Overwritten != page.Overwritten ||
		!got.More || !slices.Equal(got.Gap, page.Gap) || !slices.Equal(got.TraceIDs, []string{traceID}) {
		t.Fatalf("unexpected association response: %+v, %v", got, err)
	}
	query.CommandID = "other-input"
	if _, err := client.TraceAssociations(context.Background(), query); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unexpected error for a source returning events for the wrong command: %v", err)
	}
}

func TestTraceAssociationQueryRequiresOneExactFilter(t *testing.T) {
	for _, addition := range []string{"", "&command=move&entity=1", "&command=move&command=shoot", "&trace=0123456789abcdef0123456789abcdef"} {
		values, err := url.ParseQuery("world=world&space=space" + addition)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseTraceAssociationQuery(values); !errors.Is(err, ErrBadQuery) {
			t.Fatalf("invalid correlation filter accepted for %q: %v", values, err)
		}
	}
}
