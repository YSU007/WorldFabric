package profilemesh

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"distributed_world_engine/protocol/mesh"
)

func TestIngressHealthKeepsProbeBoundAndUsesOnlyConfiguredTargets(t *testing.T) {
	var allowedCalls, redirectedCalls atomic.Int32
	reachable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected health request %s with authorization=%t", r.URL.Path, r.Header.Get("Authorization") != "")
		}
		allowedCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer reachable.Close()
	extra := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectedCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer extra.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, extra.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	endpoints := make([]string, maxIngressHealthProbes+1)
	for i := range endpoints {
		endpoints[i] = reachable.URL
	}
	endpoints[0] = redirect.URL
	endpoints[1] = reachable.URL + "/"
	endpoints[len(endpoints)-1] = extra.URL
	config := mesh.Config{World: "world", Space: "space", Secret: "secret", ClientToken: "client"}
	runtime, err := New(config, endpoints, reachable.Client())
	if err != nil {
		t.Fatal(err)
	}
	first, ok := runtime.InspectIngressHealth(context.Background())
	second, cached := runtime.InspectIngressHealth(context.Background())
	if !ok || !cached || second != first || first.Configured != len(endpoints) || first.Probed != maxIngressHealthProbes ||
		first.Reachable != maxIngressHealthProbes-1 || first.SampledAt.IsZero() {
		t.Fatalf("unexpected sampled/cached ingress: %+v, %+v", first, second)
	}
	if allowedCalls.Load() != int32(maxIngressHealthProbes-1) || redirectedCalls.Load() != 0 {
		t.Fatalf("probe calls: allowed=%d excluded or redirected=%d", allowedCalls.Load(), redirectedCalls.Load())
	}
}
