package v1

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"distributed_world_engine/engine/foundation"
)

const (
	MaxWideViewport   = 10_000
	WideViewportPath  = Prefix + "/viewport/wide"
	WideViewportQuery = "wide-viewport"
	MaxWidePayload    = 8 << 20
	viewportMediaType = "application/x-ndjson"
)

// WideViewportInspector reads a single large regional observation at one
// Runtime sample. It has no cursor and may report truncation through Next.
type WideViewportInspector interface {
	WideViewport(context.Context, Query) (Snapshot, error)
}

type viewportManifest struct {
	Version     string   `json:"version"`
	Snapshot    Snapshot `json:"snapshot"`
	EntityCount int      `json:"entityCount"`
}

func ParseWideViewportQuery(values url.Values) (Query, error) {
	if values.Has("after") {
		return Query{}, ErrBadQuery
	}
	return parseEntityQuery(values, MaxWideViewport)
}

func wideViewportHandler(backend Backend) http.HandlerFunc {
	// A wide capture holds the Runtime read lock longer than an ordinary
	// page. Reserve at most one wide capture per Management listener.
	active := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		reader, ok := backend.(WideViewportInspector)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		query, err := ParseWideViewportQuery(r.URL.Query())
		if err != nil {
			WriteError(w, err)
			return
		}
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		default:
			WriteError(w, ErrUnavailable)
			return
		}
		snapshot, err := reader.WideViewport(r.Context(), query)
		if err != nil {
			WriteError(w, err)
			return
		}
		parts, err := encodeWideViewport(snapshot, query)
		if err != nil {
			WriteError(w, err)
			return
		}
		w.Header().Set("Content-Type", viewportMediaType)
		for _, part := range parts {
			if r.Context().Err() != nil {
				return
			}
			if _, err := w.Write(part); err != nil {
				return
			}
		}
	}
}

func encodeWideViewport(snapshot Snapshot, query Query) ([][]byte, error) {
	entities := snapshot.Entities
	snapshot.Entities = nil
	if !validViewportManifest(snapshot, query, len(entities)) {
		return nil, ErrUnavailable
	}
	parts := make([][]byte, 0, 1+(len(entities)+MaxPage-1)/MaxPage)
	remaining := MaxWidePayload
	add := func(value any) error {
		part, err := json.Marshal(value)
		if err != nil {
			return err
		}
		if len(part)+1 > MaxPayload || len(part)+1 > remaining {
			return ErrBudget
		}
		remaining -= len(part) + 1
		parts = append(parts, append(part, '\n'))
		return nil
	}
	if err := add(viewportManifest{Version: Version, Snapshot: snapshot, EntityCount: len(entities)}); err != nil {
		return nil, err
	}
	for start := 0; start < len(entities); start += MaxPage {
		if err := add(entities[start:min(start+MaxPage, len(entities))]); err != nil {
			return nil, err
		}
	}
	return parts, nil
}

func validViewportManifest(snapshot Snapshot, query Query, entities int) bool {
	logicalSample := snapshot.Tick != nil && snapshot.SimTimeNS != nil && snapshot.ProjectionSequence == nil
	workerSample := snapshot.Tick == nil && snapshot.SimTimeNS == nil && snapshot.CountScope == "worker-projection" &&
		snapshot.ProjectionSequence != nil && (*snapshot.ProjectionSequence != 0 || entities == 0) &&
		snapshot.TotalEntities != nil && *snapshot.TotalEntities >= entities
	return snapshot.InstanceID != "" && snapshot.WorldID == query.World && snapshot.SpaceID == query.Space &&
		!snapshot.SampledAt.IsZero() && snapshot.TopologyVersion != 0 && (logicalSample || workerSample) &&
		len(snapshot.Entities) == 0 && entities >= 0 && entities <= query.Limit &&
		(snapshot.Next == 0 || entities == query.Limit)
}

// WideViewport reassembles a complete bounded capture. A truncated HTTP
// response or a scope change never returns a partial baseline to the caller.
func (c *Client) WideViewport(ctx context.Context, query Query) (Snapshot, error) {
	if query.After != 0 || query.Limit <= 0 || query.Limit > MaxWideViewport {
		return Snapshot{}, ErrBadQuery
	}
	path := strings.TrimPrefix(WideViewportPath, Prefix)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(path, entityQueryValues(query)), nil)
	if err != nil {
		return Snapshot{}, ErrBadQuery
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return Snapshot{}, ctx.Err()
		}
		return Snapshot{}, ErrUnavailable
	}
	defer resp.Body.Close()
	if err := responseError(resp); err != nil {
		return Snapshot{}, err
	}
	if resp.Header.Get("Content-Type") != viewportMediaType || resp.ContentLength > MaxWidePayload {
		return Snapshot{}, ErrUnavailable
	}
	snapshot, err := readWideViewport(resp.Body, query, c.instance)
	if ctx.Err() != nil {
		return Snapshot{}, ctx.Err()
	}
	return snapshot, err
}

func readWideViewport(input io.Reader, query Query, instance string) (Snapshot, error) {
	reader := &io.LimitedReader{R: input, N: MaxWidePayload + 1}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 32<<10), MaxPayload)
	var manifest viewportManifest
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &manifest) != nil || manifest.Version != Version ||
		!validViewportManifest(manifest.Snapshot, query, manifest.EntityCount) ||
		instance != "" && manifest.Snapshot.InstanceID != instance {
		return Snapshot{}, ErrUnavailable
	}
	snapshot := manifest.Snapshot
	snapshot.Entities = make([]Entity, 0, manifest.EntityCount)
	var last foundation.EntityID
	for len(snapshot.Entities) < manifest.EntityCount {
		var rows []Entity
		if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &rows) != nil ||
			len(rows) != min(MaxPage, manifest.EntityCount-len(snapshot.Entities)) {
			return Snapshot{}, ErrUnavailable
		}
		for _, row := range rows {
			if row.ID <= last || !query.Bounds.Contains(row.Position) {
				return Snapshot{}, ErrUnavailable
			}
			last = row.ID
		}
		snapshot.Entities = append(snapshot.Entities, rows...)
	}
	if scanner.Scan() || scanner.Err() != nil || reader.N <= 0 || snapshot.Next != 0 && snapshot.Next != last {
		return Snapshot{}, ErrUnavailable
	}
	return snapshot, nil
}
