package profilemesh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestViewSpreadsColdReadsAndPrefersFreshOwner(t *testing.T) {
	const selected = foundation.EntityID(4)
	endpoints := []string{"http://first", "http://second", "http://third"}
	var visited []string
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, endpoints,
		&http.Client{Transport: guardedRouteTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			var input mesh.EntityRequest
			if err := json.NewDecoder(req.Body).Decode(&input); err != nil {
				return nil, err
			}
			visited = append(visited, req.URL.Host)
			header := make(http.Header)
			if input.ID == selected {
				header.Set(mesh.OwnerEndpointHintHeader, endpoints[2])
			}
			raw, err := json.Marshal(entity.View{ID: input.ID, Kind: "troop", Version: 2})
			if err != nil {
				return nil, err
			}
			return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
		})})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	read := func(id foundation.EntityID) {
		t.Helper()
		view, err := runtime.View(ctx, id)
		if err != nil || view.ID != id {
			t.Fatalf("entity %d view=%+v err=%v", id, view, err)
		}
	}
	for id := foundation.EntityID(1); id <= selected; id++ {
		read(id)
	}
	read(selected)
	slot := &runtime.ownerHints[selected%ownerHintSlots]
	slot.Store(&ownerHint{entity: selected, endpoint: 2, readAt: time.Now().Add(-2 * ownerHintAge)})
	read(selected)
	want := []string{"second", "third", "first", "second", "third", "second"}
	if !reflect.DeepEqual(visited, want) {
		t.Fatalf("first probes %v, want %v", visited, want)
	}
}

func TestViewRouteFallbackKeepsTerminalErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		code        int
		contentType string
		raw         string
		fallback    bool
	}{
		{"transport", 0, "", "", true},
		{"volatile", http.StatusNotImplemented, "application/json", `{"code":"persistent_mode_required"}`, true},
		{"legacy", http.StatusNotFound, "text/plain; charset=utf-8", "404 page not found\n", true},
		{"missing_entity", http.StatusNotFound, "application/json", `{"code":"entity_not_found"}`, false},
		{"unauthorized", http.StatusUnauthorized, "application/json", `{"code":"unauthorized"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const id = 3
			const primary, previous = "http://current", "http://old"
			var visited []string
			client := &http.Client{Transport: guardedRouteTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				visited = append(visited, req.URL.Host)
				if req.URL.Path != mesh.ProfileEntityPath || !mesh.Authorized(req, "peer") {
					t.Fatal("profile View changed its route or peer credential")
				}
				if req.URL.Host == "current" {
					header := make(http.Header)
					header.Set(mesh.OwnerEndpointHintHeader, primary)
					return &http.Response{StatusCode: http.StatusOK, Header: header,
						Body: io.NopCloser(strings.NewReader(`{"ID":3,"Version":2}`))}, nil
				}
				if tc.code == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				return &http.Response{StatusCode: tc.code, Header: http.Header{"Content-Type": {tc.contentType}},
					Body: io.NopCloser(strings.NewReader(tc.raw))}, nil
			})}
			runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{primary, previous}, client)
			if err != nil {
				t.Fatal(err)
			}
			runtime.rememberOwner(id, previous)
			view, err := runtime.View(context.Background(), id)
			if tc.fallback {
				if err != nil || view.ID != id || !reflect.DeepEqual(visited, []string{"old", "current"}) {
					t.Fatalf("fallback routes=%v view=%+v err=%v", visited, view, err)
				}
				if owner, ok := runtime.cachedOwner(id); !ok || owner != 0 {
					t.Fatalf("fallback did not refresh old hint: %d, %t", owner, ok)
				}
			} else {
				if !reflect.DeepEqual(visited, []string{"old"}) {
					t.Fatalf("terminal error visited other Workers: %v", visited)
				}
				if tc.code == http.StatusNotFound {
					if !errors.Is(err, entity.ErrNotFound) {
						t.Fatalf("canonical not found changed: %v", err)
					}
				} else {
					var status *mesh.HTTPError
					if !errors.As(err, &status) || status.Status != tc.code {
						t.Fatalf("unauthorized result changed: %v", err)
					}
				}
			}
		})
	}
}
