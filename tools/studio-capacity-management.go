//go:build ignore

// Measure independent wide Management polls on a disposable capacity cluster.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const pollPeriod = 250 * time.Millisecond

type countingTransport struct {
	*http.Transport
	bytes atomic.Int64
}

type countedBody struct {
	io.ReadCloser
	total *atomic.Int64
}

func (b countedBody) Read(dst []byte) (int, error) {
	n, err := b.ReadCloser.Read(dst)
	b.total.Add(int64(n))
	return n, err
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := c.Transport.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	resp.Body = countedBody{ReadCloser: resp.Body, total: &c.bytes}
	return resp, nil
}

type source struct {
	client    *v1.Client
	transport *countingTransport
	caps      v1.Capabilities
	query     v1.Query
	sequence  uint64
}

func main() {
	origins := flag.String("origins", "", "comma-separated owned loopback Management origins")
	marker := flag.String("start-file", "", "the Bot workload start marker")
	fraction := flag.Float64("viewport-fraction", 0.5, "central viewport fraction")
	timeout := flag.Duration("timeout", 10*time.Minute, "observation deadline")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	sample, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if err := measure(sample, strings.Split(*origins, ","), *marker, *fraction, *timeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func prepare(ctx context.Context, origin string) (source, error) {
	endpoint, err := url.Parse(origin)
	if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Port() == "" ||
		endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return source{}, errors.New("an explicit loopback Management origin is required")
	}
	ip, err := netip.ParseAddr(endpoint.Hostname())
	if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
		return source{}, errors.New("Management origin must be a literal loopback address")
	}
	transport := &countingTransport{Transport: &http.Transport{MaxConnsPerHost: 1, MaxResponseHeaderBytes: 8 << 10}}
	httpClient := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client, err := v1.NewClient(origin, httpClient)
	if err != nil {
		return source{}, err
	}
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	caps, err := client.Capabilities(call)
	if err != nil {
		return source{}, err
	}
	if caps.Mode != "durable-mesh" || caps.WorkerID == "" || len(caps.Spaces) != 1 ||
		!slices.Contains(caps.Queries, v1.WideViewportQuery) {
		return source{}, errors.New("Management source did not advertise an independent durable wide viewport")
	}
	return source{client: client.WithInstance(caps.InstanceID), transport: transport, caps: caps}, nil
}

func awaitMarker(ctx context.Context, marker string) (int64, error) {
	pacer := time.NewTicker(20 * time.Millisecond)
	defer pacer.Stop()
	for {
		raw, err := os.ReadFile(marker)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
		if nanoseconds, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); err == nil && nanoseconds > 0 {
			return nanoseconds, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-pacer.C:
		}
	}
}

type poll struct {
	snapshot v1.Snapshot
	err      error
	index    int
}

func pollAll(ctx context.Context, sources []source) ([]poll, error) {
	reads := make(chan poll, len(sources))
	iteration, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for i, s := range sources {
		go func() {
			view, err := s.client.WideViewport(iteration, s.query)
			reads <- poll{view, err, i}
		}()
	}
	results := make([]poll, len(sources))
	for range sources {
		result := <-reads
		if result.err != nil {
			return nil, result.err
		}
		results[result.index] = result
	}
	return results, nil
}

func measure(ctx context.Context, origins []string, marker string, fraction float64, timeout time.Duration) error {
	if len(origins) < 2 || len(origins) > 8 || marker == "" || !(fraction > 0 && fraction <= 1) ||
		timeout <= 0 || timeout > time.Hour {
		return errors.New("invalid Management probe configuration")
	}
	sources := make([]source, 0, len(origins))
	workers := make(map[foundation.NodeID]bool, len(origins))
	var scope v1.Capabilities
	var bounds foundation.Bounds
	for i, origin := range origins {
		s, err := prepare(ctx, origin)
		if err != nil {
			return err
		}
		defer s.transport.CloseIdleConnections()
		space := s.caps.Spaces[0]
		if i == 0 {
			scope = s.caps
			marginX := (space.Bounds.Max.X - space.Bounds.Min.X) * (1 - fraction) / 2
			marginY := (space.Bounds.Max.Y - space.Bounds.Min.Y) * (1 - fraction) / 2
			bounds = foundation.Bounds{Min: foundation.Vec2{X: space.Bounds.Min.X + marginX, Y: space.Bounds.Min.Y + marginY},
				Max: foundation.Vec2{X: space.Bounds.Max.X - marginX, Y: space.Bounds.Max.Y - marginY}}
		}
		if !bounds.Valid() || workers[s.caps.WorkerID] || scope.WorldID != s.caps.WorldID ||
			scope.Spaces[0].ID != space.ID || scope.Spaces[0].TopologyVersion != space.TopologyVersion ||
			scope.Spaces[0].Bounds != space.Bounds {
			return errors.New("Management sources do not describe the same initial topology")
		}
		workers[s.caps.WorkerID] = true
		s.query = v1.Query{World: scope.WorldID, Space: space.ID, Worker: s.caps.WorkerID, Bounds: bounds, Limit: v1.MaxWideViewport}
		s.transport.bytes.Store(0)
		sources = append(sources, s)
	}
	start, err := awaitMarker(ctx, marker)
	if err != nil {
		return err
	}
	at := time.Now()
	pacer := time.NewTicker(pollPeriod)
	defer pacer.Stop()
	latencies := make([]int64, 0, 256)
	visiblePeak, changed := 0, 0
	var received int64
	previous := make(map[foundation.EntityID]foundation.Vec2)
	for ctx.Err() == nil {
		before := time.Now()
		batch, err := pollAll(ctx, sources)
		if err != nil && ctx.Err() != nil {
			break
		}
		if err != nil {
			return err
		}
		positions := make(map[foundation.EntityID]foundation.Vec2, len(previous))
		hasChanges := false
		for i, result := range batch {
			view, stream := result.snapshot, &sources[i]
			if view.Next != 0 || view.TopologyVersion != scope.Spaces[0].TopologyVersion ||
				view.ProjectionSequence == nil || *view.ProjectionSequence < stream.sequence {
				return errors.New("Management viewport truncated or changed topology/sequence")
			}
			stream.sequence = *view.ProjectionSequence
			for _, entity := range view.Entities {
				if _, duplicate := positions[entity.ID]; duplicate || entity.AuthorityWorker != stream.caps.WorkerID {
					return errors.New("distinct Management sources exposed a conflicting authority")
				}
				positions[entity.ID] = entity.Position
				if old, found := previous[entity.ID]; !found || old != entity.Position {
					hasChanges = true
				}
			}
		}
		if len(latencies) >= 14_400 {
			return errors.New("Management poll sample limit reached")
		}
		latencies = append(latencies, time.Since(before).Nanoseconds())
		received = 0
		for _, s := range sources {
			received += s.transport.bytes.Load()
		}
		visiblePeak = max(visiblePeak, len(positions))
		if len(latencies) > 1 && (hasChanges || len(positions) != len(previous)) {
			changed++
		}
		previous = positions
		select {
		case <-ctx.Done():
		case <-pacer.C:
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || visiblePeak == 0 || changed < 1 {
		return errors.New("Management poll did not cover a complete changing workload")
	}
	slices.Sort(latencies)
	return json.NewEncoder(os.Stdout).Encode(struct {
		WorkloadStartNS int64             `json:"workloadStartNs"`
		WindowStartNS   int64             `json:"windowStartNs"`
		ElapsedNS       int64             `json:"elapsedNs"`
		Bounds          foundation.Bounds `json:"bounds"`
		Workers         int               `json:"workers"`
		Polls           int               `json:"completePolls"`
		ChangingPolls   int               `json:"changingPolls"`
		PeakVisible     int               `json:"peakVisible"`
		ResponseBytes   int64             `json:"responseBytes"`
		P50NS           int64             `json:"p50Ns"`
		P95NS           int64             `json:"p95Ns"`
		P99NS           int64             `json:"p99Ns"`
	}{start, at.UnixNano(), time.Since(at).Nanoseconds(), bounds, len(sources), len(latencies), changed, visiblePeak, received,
		latencies[(len(latencies)*50+99)/100-1], latencies[(len(latencies)*95+99)/100-1],
		latencies[(len(latencies)*99+99)/100-1]})
}
