package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestReadObservationRejectsInconsistentReplicaPages(t *testing.T) {
	const secret = "page-secret"
	cursor := strings.Repeat("c", 32)
	for _, mismatch := range []string{"topology", "generation", "sequence", "index", "cursor"} {
		t.Run(mismatch, func(t *testing.T) {
			var released atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request PageCursor
				if !Authorized(r, secret) || Decode(w, r, &request) != nil {
					t.Error("invalid page request")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if request.Release {
					released.Store(true)
					WriteJSON(w, http.StatusOK, Empty{})
					return
				}
				reply := ObservationPage[uint64]{Cursor: cursor, Index: request.Index, Pages: 2, TopologyVersion: 10,
					Replica: &ReplicaPageVersion{Generation: "first-generation", Base: 2, Sequence: 3},
					Items:   []uint64{1<<53 + 1},
				}
				if request.Index == 1 {
					switch mismatch {
					case "topology":
						reply.TopologyVersion++
					case "generation":
						reply.Replica.Generation = "another-generation"
					case "sequence":
						reply.Replica.Sequence++
					case "index":
						reply.Index++
					case "cursor":
						reply.Cursor = strings.Repeat("d", 32)
					}
				}
				WriteJSON(w, http.StatusOK, reply)
			}))
			defer server.Close()
			page, err := ReadObservation[uint64](context.Background(), server.Client(), server.URL, ReplicaPagePath, secret, PageCursor{})
			if !errors.Is(err, ErrObservationLimits) || len(page.Items) != 0 || !released.Load() {
				t.Fatalf("inconsistent %s page returned %+v, %v, release=%t", mismatch, page, err, released.Load())
			}
		})
	}
}

func TestReadObservationCancellationReleasesServerState(t *testing.T) {
	cursor := strings.Repeat("c", 32)
	entered := make(chan struct{})
	var released atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request PageCursor
		if err := Decode(w, r, &request); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch {
		case request.Release:
			released.Store(true)
			WriteJSON(w, http.StatusOK, Empty{})
		case request.Index == 1:
			close(entered)
			<-r.Context().Done()
		default:
			WriteJSON(w, http.StatusOK, ObservationPage[uint64]{Cursor: cursor, Pages: 2, TopologyVersion: 1, Items: []uint64{1}})
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		page, err := ReadObservation[uint64](ctx, server.Client(), server.URL, QueryPagePath, "secret", PageCursor{})
		if len(page.Items) != 0 {
			t.Error("canceled observation returned partial data")
		}
		done <- err
	}()
	select {
	case <-entered:
		cancel()
	case <-ctx.Done():
		t.Fatal("second page was not requested")
	}
	if err := <-done; !errors.Is(err, context.Canceled) || !released.Load() {
		t.Fatalf("canceled fetch returned %v; cursor released=%t", err, released.Load())
	}
}

func TestMeasuredObservationCountsAcceptedPagesWithoutRelease(t *testing.T) {
	cursor := strings.Repeat("c", 32)
	pages := []ObservationPage[uint64]{
		{Cursor: cursor, Pages: 2, TopologyVersion: 9, Items: []uint64{1, 2}},
		{Cursor: cursor, Index: 1, Pages: 2, TopologyVersion: 9, Items: []uint64{3}},
	}
	var sent atomic.Int64
	var released atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request PageCursor
		if Decode(w, r, &request) != nil {
			return
		}
		if request.Release {
			released.Store(true)
			_, _ = io.WriteString(w, `{"released":true}`)
			return
		}
		if request.Index > 1 {
			t.Errorf("invalid page index %d", request.Index)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, err := json.Marshal(pages[request.Index])
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		n, err := w.Write(body)
		if err != nil {
			t.Error(err)
		}
		sent.Add(int64(n))
	}))
	defer server.Close()
	page, size, err := ReadMeasuredObservation[uint64](context.Background(), server.Client(), server.URL,
		QueryPagePath, "fixture-key", PageCursor{})
	if err != nil || size <= 0 || int64(size) != sent.Load() || !released.Load() || len(page.Items) != 3 {
		t.Fatalf("measured pages %+v, bytes %d, sent %d, released %t: %v", page, size, sent.Load(), released.Load(), err)
	}
}
