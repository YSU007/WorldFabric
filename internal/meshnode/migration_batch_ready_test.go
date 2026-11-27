package meshnode

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type sealedReadyTestTransport struct {
	paths  []string
	status int
	body   string
}

func (t *sealedReadyTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.paths = append(t.paths, req.URL.Path)
	status, body := http.StatusOK, `{}`
	if req.URL.Path == sealedReadyPath {
		status, body = t.status, t.body
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestSealedReadySourceOnlyDowngradesAnAbsentRoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 2)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableSealedReady = true
	batch, err := source.beginTickHandoffBatch(ctx, fixture.before, tickHandoffTask{cell: target.member.Cell, indices: []int{0, 1}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := batch.prepared.SealedReady(batch.notice); !ok {
		t.Fatal("source prepared without recording wire proof")
	}
	for _, tc := range []struct {
		name   string
		status int
		body   string
		paths  []string
	}{
		{"old route", http.StatusNotFound, "404 page not found\n", []string{sealedReadyPath, readyBatchPath}},
		{"unknown store response", http.StatusServiceUnavailable, `{"code":"unavailable","message":"required mesh authority unavailable"}`, []string{sealedReadyPath}},
		{"structured missing row", http.StatusNotFound, `{"code":"entity_not_found","message":"entity unavailable"}`, []string{sealedReadyPath}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &sealedReadyTestTransport{status: tc.status, body: tc.body}
			source.http = &http.Client{Transport: transport}
			err := source.callBatchReady(ctx, batch)
			if !slices.Equal(transport.paths, tc.paths) {
				t.Fatalf("peer attempts: %v, wanted %v, %v", transport.paths, tc.paths, err)
			}
			if len(tc.paths) == 1 {
				var failure *mesh.HTTPError
				if !errors.As(err, &failure) || failure.Status != tc.status {
					t.Fatalf("expected original HTTP classification, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}

	// Plain nonloopback peer keeps the existing public-ID-only request.
	transport := &sealedReadyTestTransport{status: http.StatusOK}
	source.http = &http.Client{Transport: transport}
	batch.target.Endpoint = "http://10.1.0.1:9080"
	if err := source.callBatchReady(ctx, batch); err != nil || !slices.Equal(transport.paths, []string{readyBatchPath}) {
		t.Fatalf("private proof reached plain remote peer: %v, %v", transport.paths, err)
	}
}

func TestSealedReadyTargetRequiresOptInTransportAndPeerSecret(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	worker := fixture.nodes[1]
	for _, tc := range []struct {
		name, endpoint, remote, secret string
		enabled                        bool
		status                         int
	}{
		{"disabled", "https://worker", "10.1.0.1:2700", worker.config.Secret, false, http.StatusNotFound},
		{"outside loopback, no TLS", "http://worker", "10.1.0.1:2700", worker.config.Secret, true, http.StatusNotFound},
		{"loopback without secret", "http://127.0.0.1", "127.0.0.1:2700", "", true, http.StatusUnauthorized},
		{"TLS with secret reaches validation", "https://worker", "10.1.0.1:2700", worker.config.Secret, true, http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker.config.DurableSealedReady = tc.enabled
			request := httptest.NewRequest(http.MethodPost, tc.endpoint+sealedReadyPath, strings.NewReader(`{}`))
			request.RemoteAddr = tc.remote
			request.Header.Set("Authorization", "Bearer "+tc.secret)
			response := httptest.NewRecorder()
			worker.Handler().ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("responded %d, want %d", response.Code, tc.status)
			}
		})
	}
}

type sealedReadyRedirectTransport struct {
	status int
	hosts  []string
}

func (t *sealedReadyRedirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.hosts = append(t.hosts, req.URL.Hostname())
	return &http.Response{
		StatusCode: t.status,
		Header:     http.Header{"Location": {"http://10.1.0.1:9080/outside"}},
		Body:       io.NopCloser(strings.NewReader("redirect")),
	}, nil
}

func TestSealedReadyDoesNotForwardPrivateBodyOnRedirect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableSealedReady = true
	batch, err := source.beginTickHandoffBatch(ctx, fixture.before, tickHandoffTask{cell: target.member.Cell, indices: []int{0}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		transport := &sealedReadyRedirectTransport{status: status}
		source.http = &http.Client{Transport: transport}
		err := source.callBatchReady(ctx, batch)
		var failure *mesh.HTTPError
		if !errors.As(err, &failure) || failure.Status != status || !slices.Equal(transport.hosts, []string{"127.0.0.1"}) {
			t.Fatalf("redirect %d: reached hosts %v, error %v", status, transport.hosts, err)
		}
	}
}
