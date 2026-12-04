package profilemesh

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	maxIngressHealthProbes = 16
	ingressHealthTTL       = time.Second
)

type IngressHealth struct {
	Configured int
	Probed     int
	Reachable  int
	SampledAt  time.Time
}

// InspectIngressHealth samples the configured game listeners as seen from
// this Gateway. The health endpoint only establishes reachability.
func (r *Runtime) InspectIngressHealth(ctx context.Context) (IngressHealth, bool) {
	current := r.ingressHealth.Load()
	if current != nil && time.Since(current.SampledAt) < ingressHealthTTL {
		return *current, true
	}
	if ctx.Err() != nil || !r.ingressHealthProbe.TryLock() {
		return IngressHealth{}, false
	}
	defer r.ingressHealthProbe.Unlock()
	current = r.ingressHealth.Load()
	if current != nil && time.Since(current.SampledAt) < ingressHealthTTL {
		return *current, true
	}
	probe, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	targets := r.endpoints[:min(len(r.endpoints), maxIngressHealthProbes)]
	var reachable [maxIngressHealthProbes]bool
	var pending sync.WaitGroup
	for i, target := range targets {
		pending.Add(1)
		go func() {
			defer pending.Done()
			reachable[i] = r.ingressHealthy(probe, target)
		}()
	}
	pending.Wait()
	if ctx.Err() != nil {
		return IngressHealth{}, false
	}
	result := &IngressHealth{Configured: len(r.endpoints), Probed: len(targets), SampledAt: time.Now()}
	for _, ok := range reachable[:len(targets)] {
		if ok {
			result.Reachable++
		}
	}
	r.ingressHealth.Store(result)
	return *result, true
}

func (r *Runtime) ingressHealthy(ctx context.Context, target string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(target, "/")+"/healthz", nil)
	if err != nil {
		return false
	}
	res, err := r.guardClient.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	_, _ = io.CopyN(io.Discard, res.Body, 1024)
	return res.StatusCode == http.StatusOK
}
