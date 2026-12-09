package v1

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"slices"
	"time"
)

const (
	SpatialTileStreamQuery = "spatial-tile-stream"
	SpatialTileStreamPath  = SpatialTilesPath + "/watch"
)

// SpatialTileFrame carries a full page or absolute replacements for changed
// tiles. Page-level totals, coverage, provenance and sample time apply to both.
type SpatialTileFrame struct {
	Type     string          `json:"type"`
	StreamID string          `json:"streamId"`
	Sequence uint64          `json:"sequence,string"`
	Base     uint64          `json:"base,string,omitempty"`
	Page     SpatialTilePage `json:"page"`
}

// WithSpatialTileStreamCapability advertises the transport for a source whose
// finite tile reads are available to the current principal.
func WithSpatialTileStreamCapability(caps Capabilities) Capabilities {
	if !slices.Contains(caps.Queries, SpatialTileStreamQuery) &&
		(slices.Contains(caps.Queries, SpatialTilesQuery) || slices.Contains(caps.Queries, WorkerSpatialTilesQuery) || slices.Contains(caps.Queries, CommittedSpatialTilesQuery)) {
		caps.Queries = append(slices.Clone(caps.Queries), SpatialTileStreamQuery)
	}
	return caps
}

// SpatialTileStreamHandler samples one bounded window at a time. It requires
// the caller to enforce authorization and stream admission before invoking it.
func SpatialTileStreamHandler(read func(*http.Request, TileQuery) (SpatialTilePage, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		if values.Has("bounds") || values.Has("limit") || values.Has("offset") || values.Has("topology") || values.Has("zoom") {
			WriteError(w, ErrBadQuery)
			return
		}
		q, err := parseTileQuery(values)
		if err != nil {
			WriteError(w, err)
			return
		}
		if q.GroupKind || q.GroupCells || q.RegionalAuthority || q.GroupTimers {
			WriteError(w, ErrUnsupported)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
		defer cancel()
		streamID, err := newObservationStreamID()
		if err != nil {
			WriteError(w, err)
			return
		}
		expected := r.URL.Query().Get("instance")
		var previous SpatialTilePage
		for sequence := uint64(1); ; sequence++ {
			queryCtx, stop := context.WithTimeout(ctx, spatialTileReadTimeout)
			current, err := read(r.WithContext(queryCtx), q)
			stop()
			if err == nil && !current.Matches(q, expected) {
				err = ErrUnavailable
			}
			if err != nil || previous.InstanceID != "" && previous.InstanceID != current.InstanceID {
				if sequence == 1 {
					WriteError(w, err)
				}
				return
			}
			frame := spatialTileFrame(streamID, sequence, previous, current)
			payload, err := json.Marshal(frame)
			if err != nil || len(payload) > MaxPayload {
				if sequence == 1 {
					WriteError(w, ErrBudget)
				}
				return
			}
			if sequence == 1 {
				w.Header().Set("Content-Type", eventStreamMediaType)
				w.Header().Set("Cache-Control", "no-store")
			}
			if err := flushNDJSON(w, payload); err != nil {
				return
			}
			previous = current
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

func sameTileBaseline(previous, next SpatialTilePage) bool {
	if previous.Consistency == TileConsistencyCommitted && next.Consistency == TileConsistencyCommitted {
		if len(previous.Sources) != 1 || len(next.Sources) != 1 || previous.Sources[0].WorkerID != next.Sources[0].WorkerID ||
			previous.Sources[0].InstanceID != next.Sources[0].InstanceID {
			return false
		}
	}
	return previous.InstanceID == next.InstanceID && previous.TopologyVersion == next.TopologyVersion &&
		previous.WorldBounds == next.WorldBounds && previous.Consistency == next.Consistency && previous.StorageCluster == next.StorageCluster &&
		previous.EntityKind == next.EntityKind && previous.Population == next.Population && previous.AuthorityNode == next.AuthorityNode &&
		(previous.AuthorityCounts == nil) == (next.AuthorityCounts == nil)
}

func spatialTileFrame(id string, seq uint64, previous, current SpatialTilePage) SpatialTileFrame {
	frame := SpatialTileFrame{Type: "snapshot", StreamID: id, Sequence: seq, Page: current}
	if seq == 1 || !sameTileBaseline(previous, current) {
		return frame
	}
	frame.Type, frame.Base = "delta", seq-1
	frame.Page.Tiles = []SpatialTile{}
	for i, tile := range current.Tiles {
		if tile != previous.Tiles[i] {
			frame.Page.Tiles = append(frame.Page.Tiles, tile)
		}
	}
	return frame
}

// WatchSpatialTiles delivers validated frames and their reconstructed full pages.
// The callback should treat both as read-only. Every reconnect starts with a
// new snapshot. No history is retained across streams.
func (c *Client) WatchSpatialTiles(ctx context.Context, q TileQuery, consume func(SpatialTileFrame, SpatialTilePage) error) error {
	if q.GroupKind || q.GroupCells || q.RegionalAuthority || q.GroupTimers {
		return ErrUnsupported
	}
	if err := q.Validate(); err != nil {
		return err
	}
	if consume == nil {
		return ErrBadQuery
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint("/spatial/tiles/watch", q.params()), nil)
	if err != nil {
		return ErrBadQuery
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrUnavailable
	}
	defer resp.Body.Close()
	if err := responseError(resp); err != nil {
		return err
	}
	kind, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || kind != eventStreamMediaType {
		return ErrUnavailable
	}

	return ReadSpatialTileStream(ctx, resp.Body, q, c.instance, func(frame SpatialTileFrame, page SpatialTilePage, _ int) error {
		return consume(frame, page)
	})
}

// ReadSpatialTileStream consumes the versioned NDJSON tile protocol from an
// authenticated transport. The callback receives the decoded frame, complete
// page, and application payload size including the line delimiter.
func ReadSpatialTileStream(ctx context.Context, input io.Reader, q TileQuery, instance string,
	consume func(SpatialTileFrame, SpatialTilePage, int) error,
) error {
	if err := q.Validate(); err != nil {
		return err
	}
	if input == nil || consume == nil {
		return ErrBadQuery
	}
	lines := bufio.NewScanner(input)
	lines.Buffer(make([]byte, 4096), MaxPayload+2)
	var wireBytes int
	lines.Split(func(data []byte, atEOF bool) (advance int, token []byte, err error) {
		advance, token, err = bufio.ScanLines(data, atEOF)
		if token != nil {
			wireBytes = advance
		}
		return advance, token, err
	})
	var previous SpatialTileFrame
	var page SpatialTilePage
	for lines.Scan() {
		var frame SpatialTileFrame
		if len(lines.Bytes()) > MaxPayload || json.Unmarshal(lines.Bytes(), &frame) != nil {
			return ErrUnavailable
		}
		if previous.Sequence == 0 && frame.Sequence != 1 {
			return ErrUnavailable
		}
		next, ok := ApplySpatialTileFrame(q, instance, previous, page, frame)
		if !ok {
			return ErrUnavailable
		}
		previous, page = frame, next
		if err := consume(frame, page, wireBytes); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if lines.Err() != nil || previous.Sequence == 0 {
		return ErrUnavailable
	}
	return io.EOF
}

// ApplySpatialTileFrame reconstructs a validated tile page. A standalone
// checkpoint can start at any positive sequence. Keep the query fixed within
// a stream and pass the complete page returned by the preceding call.
func ApplySpatialTileFrame(q TileQuery, instance string, prior SpatialTileFrame, page SpatialTilePage, frame SpatialTileFrame) (SpatialTilePage, bool) {
	next := frame.Page
	if q.Validate() != nil || frame.StreamID == "" || len(frame.StreamID) > 128 || frame.Sequence == 0 ||
		(prior.Sequence != 0 && (frame.Sequence <= prior.Sequence || frame.Sequence-prior.Sequence != 1 ||
			prior.StreamID != frame.StreamID || page.InstanceID != next.InstanceID)) {
		return SpatialTilePage{}, false
	}
	switch frame.Type {
	case "snapshot":
		if frame.Base != 0 {
			return SpatialTilePage{}, false
		}
	case "delta":
		if prior.Sequence == 0 || frame.Base != prior.Sequence || !sameTileBaseline(page, next) ||
			len(page.Tiles) != int(q.Width)*int(q.Height) || len(next.Tiles) > len(page.Tiles) {
			return SpatialTilePage{}, false
		}
		next.Tiles = slices.Clone(page.Tiles)
		last := -1
		for _, tile := range frame.Page.Tiles {
			if tile.X < q.X || tile.Y < q.Y || tile.X-q.X >= q.Width || tile.Y-q.Y >= q.Height {
				return SpatialTilePage{}, false
			}
			index := int(tile.Y-q.Y)*int(q.Width) + int(tile.X-q.X)
			if index <= last || tile.Bounds != next.Tiles[index].Bounds {
				return SpatialTilePage{}, false
			}
			next.Tiles[index], last = tile, index
		}
	default:
		return SpatialTilePage{}, false
	}
	return next, next.Matches(q, instance)
}
