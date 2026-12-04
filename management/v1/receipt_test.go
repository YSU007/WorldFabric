package v1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReceiptEvidenceAcceptsEarlierV1AndRejectsScopeMismatch(t *testing.T) {
	for _, name := range []string{"earlier v1", "business", "different World", "different instance", "missing receipt"} {
		t.Run(name, func(t *testing.T) {
			value := Receipt{ID: "move", Found: true, Revision: 10}
			if name != "earlier v1" {
				value.Event = &ReceiptEvent{
					ControlScope:  ControlScope{WorldID: "world", SpaceID: "space", InstanceID: "current"},
					SchemaVersion: Version, ID: "receipt:" + strings.Repeat("a", 64), Type: CommandReceiptEventType,
					EventOrigin: PersistentBusinessEvent, EventClass: EventClassBusiness, EntityID: 7, CommandID: "move",
				}
			}
			invalid := true
			switch name {
			case "different World":
				value.Event.WorldID = "other-world"
			case "different instance":
				value.Event.InstanceID = "other-instance"
			case "missing receipt":
				value.Found = false
			default:
				invalid = false
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(value); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client, err := NewClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			got, err := client.WithInstance("current").Receipt(context.Background(), "world", "space", 7, "move")
			if invalid {
				if !errors.Is(err, ErrUnavailable) || got.Event != nil {
					t.Fatalf("returned inconsistent receipt evidence: %+v %v", got, err)
				}
			} else if err != nil || !got.Found || (got.Event == nil) != (value.Event == nil) {
				t.Fatalf("lost compatible receipt evidence: %+v %v", got, err)
			}
		})
	}
}

func TestReceiptSameOutcomeIgnoresReaderGeneration(t *testing.T) {
	original := Receipt{ID: "move", Found: true, Outcome: "applied", Owner: "east", Epoch: 2, Revision: 18,
		Event: &ReceiptEvent{ID: "original", ControlScope: ControlScope{InstanceID: "old"}}}
	reread := original
	reread.Event = &ReceiptEvent{ID: "original", ControlScope: ControlScope{InstanceID: "new"}}
	if !original.SameOutcome(reread) {
		t.Fatal("reader restart changed the canonical receipt")
	}
	reread.Event.ID = "other-cluster"
	if original.SameOutcome(reread) {
		t.Fatal("distinct business records compared equal")
	}
	reread.Event = nil
	if !original.SameOutcome(reread) {
		t.Fatal("an earlier v1 response lost the outcome comparison")
	}
	reread.Epoch++
	if original.SameOutcome(reread) {
		t.Fatal("a changed durable outcome compared equal")
	}
}
