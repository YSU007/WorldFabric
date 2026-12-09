package v1

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
)

const MotionEntityEventsQuery = "native-motion-entity-events"

const (
	NativeRuntimeEvent  = "native.runtime"
	DerivedObservation  = "sample.derived"
	MaxEventPage        = 128
	TimerEventQuery     = "event-filter-timer"
	OperationEventQuery = "event-filter-operation"
)

type EventCursor struct {
	Generation string `json:"generation"`
	Sequence   uint64 `json:"sequence,string"`
	Dropped    uint64 `json:"dropped,string"`
}

const (
	DebugObserverEventQuery  = "debug-observer-events"
	PlayerObserverEventQuery = "player-observer-events"
)

type EventQuery struct {
	World         foundation.WorldID
	Space         foundation.SpaceID
	Type          string
	Worker        foundation.NodeID
	Entity        foundation.EntityID
	Cell          foundation.CellID
	MigrationID   string
	CorrelationID string
	CommandID     string
	TraceID       string
	TimerID       string
	Operation     ReceiptOperation
	OperationID   string
	After         EventCursor
	Limit         int

	DebugObserverID      uint64
	PlayerObserverEntity foundation.EntityID
}

type EventPage struct {
	SourceID    string      `json:"sourceId"`
	Events      []Event     `json:"events"`
	Next        EventCursor `json:"next"`
	Gap         []string    `json:"gap,omitempty"`
	Overwritten uint64      `json:"overwritten,string"`
	More        bool        `json:"more"`
	CollectedAt time.Time   `json:"collectedAt"`
}

type EventReader interface {
	Events(context.Context, EventQuery) (EventPage, error)
}

func EventHandler(resolve func(*http.Request) (EventReader, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := ParseEventQuery(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		source, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		page, err := source.Events(r.Context(), q)
		reply(w, page, err)
	}
}

func ParseEventQuery(values url.Values) (EventQuery, error) {
	wid, sid, err := ParseScope(values)
	if err != nil {
		return EventQuery{}, err
	}
	query := EventQuery{
		World: wid, Space: sid, Type: values.Get("type"), Worker: foundation.NodeID(values.Get("worker")), Cell: foundation.CellID(values.Get("cell")),
		MigrationID: values.Get("migration"), CommandID: values.Get("command"), CorrelationID: values.Get("correlation"), TraceID: values.Get("trace"),
		TimerID: values.Get("timer"), Operation: ReceiptOperation(values.Get("operation")), OperationID: values.Get("operationId"),
		After: EventCursor{Generation: values.Get("generation")}, Limit: MaxEventPage,
	}
	for _, field := range []string{query.Type, string(query.Worker), string(query.Cell), query.MigrationID, query.CommandID, query.CorrelationID, query.TimerID, query.OperationID} {
		if len(field) > 256 || !utf8.ValidString(field) {
			return EventQuery{}, ErrBadQuery
		}
	}
	if !query.Operation.Valid() || (query.Operation == "") != (query.OperationID == "") ||
		query.TraceID != "" && !validHexID(query.TraceID) {
		return EventQuery{}, ErrBadQuery
	}
	sequence, dropped := values.Get("after"), values.Get("dropped")
	if query.After.Generation != "" {
		if !validHexID(query.After.Generation) {
			return EventQuery{}, ErrBadQuery
		}
		query.After.Sequence, err = strconv.ParseUint(sequence, 10, 64)
		if err != nil {
			return EventQuery{}, ErrBadQuery
		}
		query.After.Dropped, err = strconv.ParseUint(dropped, 10, 64)
		if err != nil {
			return EventQuery{}, ErrBadQuery
		}
	} else if sequence != "" || dropped != "" {
		return EventQuery{}, ErrBadQuery
	}
	query.DebugObserverID, err = exactEventObserver(values["debugObserver"])
	if err != nil {
		return EventQuery{}, err
	}
	player, err := exactEventObserver(values["playerObserver"])
	if err != nil || player != 0 && query.DebugObserverID != 0 {
		return EventQuery{}, ErrBadQuery
	}
	query.PlayerObserverEntity = foundation.EntityID(player)
	if entity := values.Get("entity"); entity != "" {
		id, err := strconv.ParseUint(entity, 10, 64)
		if err != nil || id == 0 {
			return EventQuery{}, ErrBadQuery
		}
		query.Entity = foundation.EntityID(id)
	}
	if limit := values.Get("limit"); limit != "" {
		query.Limit, err = strconv.Atoi(limit)
		if err != nil || query.Limit < 1 || query.Limit > MaxEventPage {
			return EventQuery{}, ErrBadQuery
		}
	}
	return query, nil
}

func exactEventObserver(ids []string) (uint64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	if len(ids) != 1 || len(ids[0]) > 20 {
		return 0, ErrBadQuery
	}
	id, err := strconv.ParseUint(ids[0], 10, 64)
	if err != nil || id == 0 || strconv.FormatUint(id, 10) != ids[0] {
		return 0, ErrBadQuery
	}
	return id, nil
}

func validHexID(value string) bool {
	var id [16]byte
	if len(value) != hex.EncodedLen(len(id)) {
		return false
	}
	_, err := hex.Decode(id[:], []byte(value))
	return err == nil
}

func eventQueryParams(q EventQuery) url.Values {
	values := scope(q.World, q.Space)
	values.Set("cell", string(q.Cell))
	values.Set("type", q.Type)
	values.Set("worker", string(q.Worker))
	values.Set("migration", q.MigrationID)
	values.Set("command", q.CommandID)
	if q.CorrelationID != "" {
		values.Set("correlation", q.CorrelationID)
	}
	values.Set("trace", q.TraceID)
	if q.TimerID != "" {
		values.Set("timer", q.TimerID)
	}
	if q.Operation != "" || q.OperationID != "" {
		values.Set("operation", string(q.Operation))
		values.Set("operationId", q.OperationID)
	}
	if q.DebugObserverID != 0 {
		values.Set("debugObserver", strconv.FormatUint(q.DebugObserverID, 10))
	}
	if q.PlayerObserverEntity != 0 {
		values.Set("playerObserver", strconv.FormatUint(uint64(q.PlayerObserverEntity), 10))
	}
	if q.Entity != 0 {
		values.Set("entity", strconv.FormatUint(uint64(q.Entity), 10))
	}
	if q.Limit != 0 {
		values.Set("limit", strconv.Itoa(q.Limit))
	}
	if q.After.Generation != "" {
		values.Set("generation", q.After.Generation)
		values.Set("after", strconv.FormatUint(q.After.Sequence, 10))
		values.Set("dropped", strconv.FormatUint(q.After.Dropped, 10))
	}
	return values
}

func (c *Client) Events(ctx context.Context, q EventQuery) (EventPage, error) {
	var result EventPage
	if err := c.get(ctx, "/events", eventQueryParams(q), &result); err != nil {
		return EventPage{}, err
	}
	if !validEventPage(result, q) {
		return EventPage{}, ErrUnavailable
	}
	return result, nil
}

func validEventCursor(next EventCursor, gap []string, after EventCursor) bool {
	if !validHexID(next.Generation) {
		return false
	}
	if after.Generation == "" {
		return true
	}
	generationChanged := next.Generation != after.Generation
	return generationChanged == slices.Contains(gap, "generation_changed") &&
		(generationChanged || slices.Contains(gap, "cursor_ahead") ||
			next.Sequence >= after.Sequence && next.Dropped >= after.Dropped)
}

func validEventPage(result EventPage, q EventQuery) bool {
	if result.SourceID == "" || q.Worker != "" && result.SourceID != string(q.Worker) || result.CollectedAt.IsZero() ||
		!validEventCursor(result.Next, result.Gap, q.After) || len(result.Events) > MaxEventPage ||
		(q.Limit > 0 && len(result.Events) > q.Limit) {
		return false
	}
	var previous uint64
	if q.After.Generation == result.Next.Generation && !slices.Contains(result.Gap, "cursor_ahead") {
		previous = q.After.Sequence
	}
	for _, event := range result.Events {
		if event.SchemaVersion != Version || event.EventOrigin != NativeRuntimeEvent ||
			event.WorldID != q.World || event.SpaceID != q.Space || event.SourceID != result.SourceID ||
			event.SourceGeneration != result.Next.Generation || event.Sequence <= previous || event.Sequence > result.Next.Sequence ||
			(q.Type != "" && event.Type != q.Type) || (q.Entity != 0 && event.EntityID != q.Entity) ||
			(q.Cell != "" && !eventMatchesCell(event, q.Cell)) || (q.CommandID != "" && event.CommandID != q.CommandID) ||
			(q.MigrationID != "" && event.MigrationID != q.MigrationID) || (q.TraceID != "" && event.TraceID != q.TraceID) ||
			(q.CorrelationID != "" && event.CorrelationID != q.CorrelationID) ||
			(q.TimerID != "" && event.TimerID != q.TimerID) ||
			(q.OperationID != "" && (event.Operation != q.Operation || event.OperationID != q.OperationID)) {
			return false
		}
		if q.DebugObserverID != 0 {
			payload, _ := event.Payload.(map[string]any)
			if payload["scope"] != "debug" || payload["observerId"] != strconv.FormatUint(q.DebugObserverID, 10) {
				return false
			}
		}
		if q.PlayerObserverEntity != 0 {
			payload, _ := event.Payload.(map[string]any)
			if payload["scope"] != "player_projection" || payload["observerEntity"] != strconv.FormatUint(uint64(q.PlayerObserverEntity), 10) {
				return false
			}
		}
		previous = event.Sequence
	}
	return true
}

func eventMatchesCell(event Event, cell foundation.CellID) bool {
	if event.CellID == cell || slices.Contains(event.RelatedCells, cell) {
		return true
	}
	// Early v1 Worker responses exposed secondary Cells in their type-specific payloads.
	payload, _ := event.Payload.(map[string]any)
	for _, field := range [...]string{"authorityCell", "sourceCell", "previousCell", "targetCell"} {
		if name, ok := payload[field].(string); ok && name == string(cell) {
			return true
		}
	}
	return false
}
