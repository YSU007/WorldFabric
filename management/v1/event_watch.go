package v1

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"time"
)

const eventStreamMediaType = "application/x-ndjson"

// serveEventWatch streams resumable pages. It never queues pages for a slow
// reader and uses the same filtering and gap semantics as the finite endpoint.
func serveEventWatch(w http.ResponseWriter, r *http.Request, backend Backend) {
	query, err := ParseEventQuery(r.URL.Query())
	if err != nil {
		WriteError(w, err)
		return
	}
	source, ok := backend.(EventReader)
	if !ok {
		WriteError(w, ErrUnsupported)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	started := false
	for {
		queryCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		page, err := source.Events(queryCtx, query)
		stop()
		if err != nil {
			if !started {
				WriteError(w, err)
			}
			return
		}
		payload, err := json.Marshal(page)
		if err != nil || len(payload) > MaxPayload {
			if !started {
				WriteError(w, ErrBudget)
			}
			return
		}
		if !started {
			w.Header().Set("Content-Type", eventStreamMediaType)
		}
		if err := flushNDJSON(w, payload); err != nil {
			return
		}
		started = true
		query.After = page.Next
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func flushNDJSON(w http.ResponseWriter, payload []byte) error {
	control := http.NewResponseController(w)
	if err := control.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	if _, err := w.Write(append(payload, '\n')); err != nil {
		return err
	}
	return control.Flush()
}

// WatchEvents reads bounded native event pages until cancellation, closure or
// a callback error. Callers can reconnect using the last successfully consumed
// page's Next cursor and can inspect its Gap before processing events.
func (c *Client) WatchEvents(ctx context.Context, query EventQuery, consume func(EventPage) error) error {
	if consume == nil {
		return ErrBadQuery
	}
	endpoint := c.endpoint("/events/watch", eventQueryParams(query))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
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
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != eventStreamMediaType {
		return ErrUnavailable
	}

	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(make([]byte, 4096), MaxPayload+2)
	for lines.Scan() {
		var page EventPage
		if len(lines.Bytes()) > MaxPayload || json.Unmarshal(lines.Bytes(), &page) != nil || !validEventPage(page, query) {
			return fmt.Errorf("%w: invalid event stream page", ErrUnavailable)
		}
		if err := consume(page); err != nil {
			return err
		}
		query.After = page.Next
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if lines.Err() != nil {
		return ErrUnavailable
	}
	return io.EOF
}
