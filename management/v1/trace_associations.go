package v1

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
)

// TraceAssociationPath lists the bounded native event references for one operation or entity.
const (
	TraceAssociationPath  = Prefix + "/traces/associations"
	TraceAssociationQuery = "trace-associations"
)

func WithTraceAssociationCapability(caps Capabilities) Capabilities {
	if slices.Contains(caps.Queries, "native-events") && !slices.Contains(caps.Queries, TraceAssociationQuery) {
		caps.Queries = append(slices.Clone(caps.Queries), TraceAssociationQuery)
	}
	return caps
}

type TraceAssociationPage struct {
	WorldID     foundation.WorldID `json:"worldId"`
	SpaceID     foundation.SpaceID `json:"spaceId"`
	SourceID    string             `json:"sourceId"`
	TraceIDs    []string           `json:"traceIds"`
	Next        EventCursor        `json:"next"`
	Gap         []string           `json:"gap,omitempty"`
	Overwritten uint64             `json:"overwritten,string"`
	More        bool               `json:"more"`
	CollectedAt time.Time          `json:"collectedAt"`
}

// ParseTraceAssociationQuery validates one exact correlation filter and reuses
// the event source's cursor, loss counters, and pagination semantics.
func ParseTraceAssociationQuery(values url.Values) (EventQuery, error) {
	for _, key := range []string{"worker", "command", "migration", "correlation", "entity", "generation", "after", "dropped", "limit"} {
		if len(values[key]) > 1 {
			return EventQuery{}, ErrBadQuery
		}
	}
	q, err := ParseEventQuery(values)
	if err != nil || q.Type != "" || q.Cell != "" || q.TraceID != "" || q.TimerID != "" || q.Operation != "" {
		return EventQuery{}, ErrBadQuery
	}
	filters := 0
	for _, present := range []bool{q.Entity != 0, q.CommandID != "", q.MigrationID != "", q.CorrelationID != ""} {
		if present {
			filters++
		}
	}
	if filters != 1 {
		return EventQuery{}, ErrBadQuery
	}
	return q, nil
}

func TraceAssociationHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := ParseTraceAssociationQuery(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(EventReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		page, err := reader.Events(r.Context(), q)
		if err != nil {
			WriteError(w, err)
			return
		}
		if !validEventPage(page, q) {
			WriteError(w, ErrUnavailable)
			return
		}
		out := TraceAssociationPage{WorldID: q.World, SpaceID: q.Space, SourceID: page.SourceID,
			TraceIDs: make([]string, 0), Next: page.Next, Gap: page.Gap, More: page.More,
			Overwritten: page.Overwritten, CollectedAt: page.CollectedAt}
		for _, event := range page.Events {
			if id := event.TraceID; validAssociationTraceID(id) && !slices.Contains(out.TraceIDs, id) {
				out.TraceIDs = append(out.TraceIDs, id)
			}
		}
		reply(w, out, nil)
	}
}

func (c *Client) TraceAssociations(ctx context.Context, query EventQuery) (TraceAssociationPage, error) {
	values := eventQueryParams(query)
	q, err := ParseTraceAssociationQuery(values)
	if err != nil {
		return TraceAssociationPage{}, err
	}
	var result TraceAssociationPage
	if err := c.get(ctx, "/traces/associations", values, &result); err != nil {
		return TraceAssociationPage{}, err
	}
	if result.WorldID != q.World || result.SpaceID != q.Space ||
		result.SourceID == "" || q.Worker != "" && result.SourceID != string(q.Worker) ||
		result.CollectedAt.IsZero() || !validEventCursor(result.Next, result.Gap, q.After) ||
		result.TraceIDs == nil || len(result.TraceIDs) > q.Limit {
		return TraceAssociationPage{}, ErrUnavailable
	}
	for i, id := range result.TraceIDs {
		if !validAssociationTraceID(id) || slices.Contains(result.TraceIDs[:i], id) {
			return TraceAssociationPage{}, ErrUnavailable
		}
	}
	return result, nil
}

func validAssociationTraceID(id string) bool {
	return id != "00000000000000000000000000000000" && validHexID(id) && id == strings.ToLower(id)
}
