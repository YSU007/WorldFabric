package v1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type blockedTileReader struct {
	Backend
	deadline time.Time
	err      error
}

func (r *blockedTileReader) SpatialTiles(ctx context.Context, _ TileQuery) (SpatialTilePage, error) {
	r.deadline, _ = ctx.Deadline()
	<-ctx.Done()
	r.err = ctx.Err()
	// Even a late successful result must not replace the deadline error.
	return SpatialTilePage{LogicalCount: 42}, nil
}

func TestSpatialTileHandlerEnforcesFiniteQueryDeadline(t *testing.T) {
	for _, test := range []struct {
		name    string
		timeout time.Duration
	}{
		{"default", spatialTileReadTimeout},
		{"parent", 35 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			if test.name == "parent" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, test.timeout)
				defer cancel()
			}
			backend := &blockedTileReader{}
			var resolvedAt, resolvedDeadline time.Time
			handle := SpatialTilesHandler(func(r *http.Request) (Backend, error) {
				resolvedAt = time.Now()
				resolvedDeadline, _ = r.Context().Deadline()
				return backend, nil
			})
			response := httptest.NewRecorder()
			start := time.Now()
			handle.ServeHTTP(response, httptest.NewRequest(http.MethodGet, SpatialTilesPath+"?world=world&space=space", nil).WithContext(ctx))
			earliest, latest := start.Add(test.timeout), resolvedAt.Add(test.timeout)
			if parentDeadline, ok := ctx.Deadline(); ok {
				earliest, latest = parentDeadline, parentDeadline
			}
			if response.Code != http.StatusGatewayTimeout || !errors.Is(backend.err, context.DeadlineExceeded) ||
				!resolvedDeadline.Equal(backend.deadline) || backend.deadline.Before(earliest) || backend.deadline.After(latest) {
				t.Fatalf("read failed to respect its request budget: status %d, read error %v, resolver %s, read %s", response.Code, backend.err, resolvedDeadline, backend.deadline)
			}
			var failure Failure
			if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil || failure.Code != "timeout" {
				t.Fatalf("invalid tile deadline failure %v: %s", err, response.Body.String())
			}
		})
	}
}

type sizedTileReader struct {
	Backend
	page SpatialTilePage
}

func (reader sizedTileReader) SpatialTiles(context.Context, TileQuery) (SpatialTilePage, error) {
	return reader.page, nil
}

func TestSpatialTileHandlerEnforcesFiniteResponseBudget(t *testing.T) {
	base := SpatialTilePage{InstanceID: "provider", EntityKind: "s"}
	encoded, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		extra int
	}{
		{"at byte limit", 0}, {"one byte above limit", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := base
			// A sized test result exercises the same encoder used for actual
			// Runtime pages. Include a multibyte rune to catch character counting.
			page.EntityKind = "界" + strings.Repeat("x", MaxPayload-len(encoded)-2+tc.extra)
			handler := SpatialTilesHandler(func(*http.Request) (Backend, error) { return sizedTileReader{page: page}, nil })
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, SpatialTilesPath+"?world=world&space=space", nil))
			if tc.extra == 0 {
				if response.Code != http.StatusOK || response.Body.Len() != MaxPayload {
					t.Fatalf("expected full response at the limit: HTTP %d, bytes %d", response.Code, response.Body.Len())
				}
				return
			}
			var failure Failure
			if response.Code != http.StatusUnprocessableEntity || json.Unmarshal(response.Body.Bytes(), &failure) != nil ||
				failure.Code != "budget_exceeded" || response.Body.Len() >= MaxPayload {
				t.Fatalf("oversized result failed to produce a bounded error: HTTP %d, code %q, bytes %d",
					response.Code, failure.Code, response.Body.Len())
			}
		})
	}
}
