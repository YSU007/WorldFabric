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
	case errors.Is(err, ErrUnauthenticated):
		status, failure = http.StatusUnauthorized, Failure{"unauthenticated", err.Error()}
	case errors.Is(err, ErrForbidden):
		status, failure = http.StatusForbidden, Failure{"permission_denied", err.Error()}
	case errors.Is(err, ErrRateLimited):
		status, failure = http.StatusTooManyRequests, Failure{"rate_limited", err.Error()}
	case errors.Is(err, ErrBadQuery):
		status, failure = http.StatusBadRequest, Failure{"invalid_query", err.Error()}
	case errors.Is(err, ErrRequestTooLarge):
		status, failure = http.StatusRequestEntityTooLarge, Failure{"request_too_large", ErrRequestTooLarge.Error()}
	case errors.Is(err, ErrNotFound):
		status, failure = http.StatusNotFound, Failure{"not_found", err.Error()}
	case errors.Is(err, ErrConflict):
		status, failure = http.StatusConflict, Failure{"conflict", ErrConflict.Error()}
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
		reply(w, WithSpatialTileRegionCapability(WithSpatialTileStreamCapability(WithTraceAssociationCapability(result))), err)
	})
	mux.HandleFunc("GET "+Prefix+"/events", EventHandler(func(*http.Request) (EventReader, error) {
		source, ok := backend.(EventReader)
		if !ok {
			return nil, ErrUnsupported
		}
		return source, nil
	}))
	mux.HandleFunc("GET "+Prefix+"/storage", StorageHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+TopologyProgressPath, TopologyProgressHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+Prefix+"/topology", TopologyHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+TraceAssociationPath, TraceAssociationHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+Prefix+"/traces/{trace}", TraceHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+Prefix+"/snapshot", func(w http.ResponseWriter, r *http.Request) {
		query, err := ParseQuery(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.Snapshot(r.Context(), query)
		reply(w, result, err)
	})
	mux.HandleFunc("GET "+ChunkPopulationPath, ChunkPopulationWindowHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+ChunkPopulationPath+"/{x}/{y}", ChunkPopulationHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+ChunkPath+"/{x}/{y}", ChunkHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+PlayerObserverPath, PlayerObserverHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+PlayerObserverDensityPath, PlayerObserverDensityHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+DebugObserversPath, DebugObserversHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+BoundaryGhostRegionsPath, BoundaryGhostRegionsHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+WorldOverviewPath, WorldOverviewHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+SpatialTilesPath, SpatialTilesHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
	mux.HandleFunc("GET "+WideViewportPath, wideViewportHandler(backend))
	mux.HandleFunc("GET "+ViewportPath, func(w http.ResponseWriter, r *http.Request) {
		query, err := ParseViewportQuery(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(ViewportInspector)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.Viewport(r.Context(), query)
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
	mux.HandleFunc("GET "+Prefix+"/entity/{id}/ghosts", BoundaryGhostHandler(func(*http.Request) (Backend, error) {
		return backend, nil
	}))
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
	unsupportedWrite := func(w http.ResponseWriter, _ *http.Request) { WriteError(w, ErrUnsupported) }
	mux.HandleFunc("POST "+ControlPath, unsupportedWrite)
	mux.HandleFunc("POST "+DebugObserverControlPath, unsupportedWrite)
	mux.HandleFunc("POST "+AuthorityOffloadPath, unsupportedWrite)
	active := make(chan struct{}, 8)
	streams := make(chan struct{}, 4)
	eventStreams := make(chan struct{}, 4)
	tileStreams := make(chan struct{}, 4)
	tileWatch := SpatialTileStreamHandler(func(r *http.Request, q TileQuery) (SpatialTilePage, error) {
		source, ok := backend.(SpatialTileReader)
		if !ok {
			return SpatialTilePage{}, ErrUnsupported
		}
		return source.SpatialTiles(r.Context(), q)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(VersionHeader, Version)
		slots := active
		var stream func(http.ResponseWriter, *http.Request, Backend)
		if r.Method == http.MethodGet {
			switch r.URL.Path {
			case Prefix + "/events/watch":
				slots, stream = eventStreams, serveEventWatch
			case Prefix + "/observe":
				slots, stream = streams, serveObservation
			case SpatialTileStreamPath:
				slots, stream = tileStreams, func(w http.ResponseWriter, r *http.Request, _ Backend) { tileWatch(w, r) }
			}
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			WriteError(w, ErrUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := checkReadInstance(ctx, backend, r.URL.RawQuery); err != nil {
			WriteError(w, err)
			return
		}
		if stream != nil {
			cancel()
			stream(w, r, backend)
			return
		}
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// checkReadInstance validates the process identity before any scoped read or
// streaming response. Built-in adapters can supply it without inspecting state.
func checkReadInstance(ctx context.Context, backend Backend, rawQuery string) error {
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return ErrBadQuery
	}
	instances, present := query["instance"]
	if !present {
		return nil
	}
	if len(instances) != 1 || instances[0] == "" || len(instances[0]) > 128 {
		return ErrBadQuery
	}
	var current string
	if identified, ok := backend.(interface{ InstanceID() string }); ok {
		current = identified.InstanceID()
	} else {
		caps, err := backend.Capabilities(ctx)
		if err != nil {
			return err
		}
		current = caps.InstanceID
	}
	if instances[0] != current {
		return ErrUnavailable
	}
	return nil
}

func reply(w http.ResponseWriter, value any, err error) {
	if err != nil {
		WriteError(w, err)
	} else {
		WriteJSON(w, value)
	}
}

// ParseScope requires an explicit World and Space for a Space inspection.
func ParseScope(values url.Values) (foundation.WorldID, foundation.SpaceID, error) {
	world, err := ParseWorldScope(values)
	space := values["space"]
	if err != nil || len(space) != 1 || space[0] == "" || len(space[0]) > 128 || !utf8.ValidString(space[0]) {
		return "", "", ErrBadQuery
	}
	return world, foundation.SpaceID(space[0]), nil
}

// ParseQuery requires a closed rectangular viewport so callers cannot
// unintentionally request an entire world.
func ParseQuery(values url.Values) (Query, error) {
	return parseEntityQuery(values, MaxPage)
}

// ParseViewportQuery validates the cursor-free expanded viewport contract.
func ParseViewportQuery(values url.Values) (Query, error) {
	if values.Has("after") {
		return Query{}, ErrBadQuery
	}
	return parseEntityQuery(values, MaxViewport)
}

func parseEntityQuery(values url.Values, maximum int) (Query, error) {
	for _, key := range []string{"bounds", "limit", "after", "cell", "authorityCell", "worker", "kind"} {
		if len(values[key]) > 1 {
			return Query{}, ErrBadQuery
		}
	}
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
	limit := maximum
	if raw := values.Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit <= 0 || limit > maximum {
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
		key := r.URL.Query().Get("command")
		operation := ReceiptOperation(r.URL.Query().Get("operation"))
		if err != nil || parseErr != nil || id == 0 || !operation.Valid() || len(key) == 0 || len(key) > 256 || !utf8.ValidString(key) {
			WriteError(w, ErrBadQuery)
			return
		}
		backend, err := selectBackend(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		if operation != "" {
			reader, ok := backend.(OperationReceiptInspector)
			if !ok {
				WriteError(w, ErrUnsupported)
				return
			}
			value, err := reader.OperationReceipt(r.Context(), wid, sid, foundation.EntityID(id), operation, key)
			reply(w, value, err)
			return
		}
		reader, ok := backend.(ReceiptInspector)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		value, err := reader.Receipt(r.Context(), wid, sid, foundation.EntityID(id), key)
		reply(w, value, err)
	}
}
