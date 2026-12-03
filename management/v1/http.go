package v1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
)

type Failure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func WriteError(w http.ResponseWriter, err error) {
	failure := Failure{Code: "internal", Message: "management request failed"}
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrBadQuery):
		status, failure = http.StatusBadRequest, Failure{"invalid_query", err.Error()}
	case errors.Is(err, ErrNotFound):
		status, failure = http.StatusNotFound, Failure{"not_found", err.Error()}
	case errors.Is(err, ErrUnsupported):
		status, failure = http.StatusNotImplemented, Failure{"unsupported", err.Error()}
	case errors.Is(err, ErrBudget):
		status, failure = http.StatusUnprocessableEntity, Failure{"budget_exceeded", err.Error()}
	case errors.Is(err, ErrUnavailable):
		status, failure = http.StatusServiceUnavailable, Failure{"unavailable", ErrUnavailable.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		status, failure = http.StatusGatewayTimeout, Failure{"timeout", "inspection timed out"}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(failure)
}

func WriteJSON(w http.ResponseWriter, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		WriteError(w, err)
		return
	}
	if len(data) > MaxPayload {
		WriteError(w, ErrBudget)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func Handler(backend Backend) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+Prefix+"/capabilities", func(w http.ResponseWriter, r *http.Request) {
		result, err := backend.Capabilities(r.Context())
		reply(w, result, err)
	})
	mux.HandleFunc("GET "+Prefix+"/snapshot", func(w http.ResponseWriter, r *http.Request) {
		query, err := ParseQuery(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.Snapshot(r.Context(), query)
		reply(w, result, err)
	})
	mux.HandleFunc("GET "+Prefix+"/entity/{id}", func(w http.ResponseWriter, r *http.Request) {
		wid, sid, err := ParseScope(r.URL.Query())
		id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil || parseErr != nil || id == 0 {
			WriteError(w, ErrBadQuery)
			return
		}
		result, err := backend.Entity(r.Context(), wid, sid, foundation.EntityID(id))
		reply(w, result, err)
	})
	mux.HandleFunc("GET "+Prefix+"/entity/{id}/receipt", ReceiptHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+Prefix+"/diagnostics", func(w http.ResponseWriter, r *http.Request) {
		wid, sid, err := ParseScope(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.Diagnostics(r.Context(), wid, sid)
		reply(w, result, err)
	})
	mux.HandleFunc("POST "+Prefix+"/control", func(w http.ResponseWriter, _ *http.Request) {
		WriteError(w, ErrUnsupported)
	})
	active := make(chan struct{}, 8)
	streams := make(chan struct{}, 4)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == Prefix+"/observe" {
			select {
			case streams <- struct{}{}:
				defer func() { <-streams }()
			default:
				WriteError(w, ErrUnavailable)
				return
			}
			serveObservation(w, r, backend)
			return
		}
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		default:
			WriteError(w, ErrUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

func reply(w http.ResponseWriter, value any, err error) {
	if err != nil {
		WriteError(w, err)
	} else {
		WriteJSON(w, value)
	}
}

// ParseScope requires an explicit world and space on every inspection request.
func ParseScope(values url.Values) (foundation.WorldID, foundation.SpaceID, error) {
	worldID, spaceID := values.Get("world"), values.Get("space")
	if worldID == "" || spaceID == "" || len(worldID) > 128 || len(spaceID) > 128 {
		return "", "", ErrBadQuery
	}
	return foundation.WorldID(worldID), foundation.SpaceID(spaceID), nil
}

// ParseQuery requires a closed rectangular viewport so callers cannot
// unintentionally request an entire world.
func ParseQuery(values url.Values) (Query, error) {
	worldID, spaceID, err := ParseScope(values)
	if err != nil {
		return Query{}, err
	}
	parts := strings.Split(values.Get("bounds"), ",")
	if len(parts) != 4 {
		return Query{}, ErrBadQuery
	}
	var coords [4]float64
	for i := range coords {
		coords[i], err = strconv.ParseFloat(parts[i], 64)
		if err != nil {
			return Query{}, ErrBadQuery
		}
	}
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: coords[0], Y: coords[1]}, Max: foundation.Vec2{X: coords[2], Y: coords[3]},
	}
	if !bounds.Valid() {
		return Query{}, ErrBadQuery
	}
	limit := MaxPage
	if raw := values.Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit <= 0 || limit > MaxPage {
			return Query{}, ErrBadQuery
		}
	}
	var after uint64
	if raw := values.Get("after"); raw != "" {
		after, err = strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return Query{}, ErrBadQuery
		}
	}
	cell, owner, worker, kind := values.Get("cell"), values.Get("authorityCell"), values.Get("worker"), values.Get("kind")
	if len(cell) > 128 || len(owner) > 128 || len(worker) > 128 || len(kind) > 128 {
		return Query{}, ErrBadQuery
	}
	return Query{World: worldID, Space: spaceID, Bounds: bounds, Limit: limit, After: foundation.EntityID(after),
		Cell: foundation.CellID(cell), AuthorityCell: foundation.CellID(owner), Worker: foundation.NodeID(worker), Kind: kind}, nil
}

// ReceiptHandler shares the scoped request contract across management and
// the Studio proxy. Selection happens only after input validation.
func ReceiptHandler(selectBackend func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		wid, sid, err := ParseScope(r.URL.Query())
		id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
		operation := r.URL.Query().Get("command")
		if err != nil || parseErr != nil || id == 0 || len(operation) == 0 || len(operation) > 256 || !utf8.ValidString(operation) {
			WriteError(w, ErrBadQuery)
			return
		}
		backend, err := selectBackend(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(ReceiptInspector)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		value, err := reader.Receipt(r.Context(), wid, sid, foundation.EntityID(id), operation)
		reply(w, value, err)
	}
}
