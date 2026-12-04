package load

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

type viewportStats struct {
	timings   []int64
	views     int
	bytes     uint64
	snapshots int
	deltas    int
	err       error
}

func measure(ctx context.Context, config Config, mode string, connect StreamConnector, progress *phaseProgress) (Phase, error) {
	start := time.Now()
	sample, err := createWorld(ctx, config)
	if err != nil {
		return Phase{}, err
	}
	groupOfObservers, err := openObservers(sample, config)
	if err != nil {
		return Phase{}, err
	}
	defer func() { closeObservers(groupOfObservers) }()
	phase := Phase{Mode: mode, SetupNS: time.Since(start).Nanoseconds()}
	var client *v1.Client
	var bodyBytes atomic.Uint64
	if mode != RuntimeOnly {
		var stop func()
		client, stop, err = startManagement(sample, &bodyBytes)
		if err != nil {
			return Phase{}, err
		}
		defer stop()
	}

	duration := time.Duration(config.DurationMS) * time.Millisecond
	snapshotInterval := time.Duration(config.IntervalMS) * time.Millisecond
	var stream StreamClient
	var capabilities v1.Capabilities
	if mode == StudioIdle || mode == StudioStream {
		var stop func()
		stream, stop, err = connect(ctx, client, snapshotInterval)
		if err != nil {
			return Phase{}, err
		}
		defer stop()
		capabilities, err = stream.Capabilities(ctx)
		if err != nil {
			return Phase{}, err
		}
		if capabilities.WorldID != sample.kernel.ID() || len(capabilities.Spaces) != 1 ||
			capabilities.Spaces[0].ID != sample.space.ID() {
			return Phase{}, errors.New("Studio is attached to a different benchmark scope")
		}
	}
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	phase.HeapBeforeBytes = heap.HeapAlloc
	progress.advance(measuring)
	window, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	start = time.Now()
	ticks := make([]int64, 0, int(duration/TickInterval))
	var group sync.WaitGroup
	stats := make(chan viewportStats, config.Consumers)
	consumerFailed := make(chan struct{}, 1)
	failConsumer := func() {
		select {
		case consumerFailed <- struct{}{}:
		default:
		}
	}
	if mode == ManagementLive || mode == StudioStream {
		for range config.Consumers {
			group.Add(1)
			go func() {
				defer group.Done()
				var result viewportStats
				if mode == StudioStream {
					result = observeStream(window, stream, config, capabilities, progress)
				} else {
					result = observe(window, client, config, snapshotInterval, progress)
				}
				stats <- result
				if result.err != nil {
					failConsumer()
				}
			}()
		}
	}
	var observerWork ObserverWork
	var observerErr error
	if len(groupOfObservers) != 0 {
		group.Add(1)
		go func() {
			defer group.Done()
			observerWork, observerErr = observeRuntime(window, config, groupOfObservers)
			if observerErr != nil {
				failConsumer()
			}
		}()
	}
	err = continueTicks(window, sample, &ticks, consumerFailed, progress)
	phase.ElapsedNS = time.Since(start).Nanoseconds()
	cancel()
	group.Wait()
	close(stats)
	if err != nil {
		return Phase{}, err
	}
	if err := ctx.Err(); err != nil {
		return Phase{}, err
	}
	if observerErr != nil {
		return Phase{}, observerErr
	}
	if len(groupOfObservers) != 0 {
		if observerWork.Pulls < len(groupOfObservers) || observerWork.Enters < len(groupOfObservers) {
			return Phase{}, errors.New("Runtime did not produce all observer baselines")
		}
		phase.RuntimeObservers = &observerWork
	}

	var observationLatencies []int64
	var socketBytes uint64
	for result := range stats {
		if result.err != nil {
			return Phase{}, result.err
		}
		if result.views == 0 {
			return Phase{}, errors.New("an observer completed no validated viewport samples")
		}
		observationLatencies = append(observationLatencies, result.timings...)
		phase.ViewSamples += result.views
		socketBytes += result.bytes
		phase.StreamSnapshots += result.snapshots
		phase.StreamDeltas += result.deltas
	}
	if mode == ManagementLive || mode == StudioStream {
		retained := config.Visible
		phase.ObservedEntities = &retained
		latency := percentiles(observationLatencies)
		if mode == ManagementLive {
			phase.PageRequests, phase.ManagementLatency = latency.Samples, &latency
			bytes := bodyBytes.Load()
			phase.JSONBodyBytes = &bytes
		} else {
			phase.StreamBytes, phase.StreamLag = &socketBytes, &latency
			throughput := socketBytes * uint64(time.Second) / uint64(phase.ElapsedNS)
			phase.StreamBytesPerSecond = &throughput
			bytes := bodyBytes.Load()
			phase.JSONBodyBytes = &bytes
		}
	}
	phase.EngineTicks, phase.TickLatency = len(ticks), percentiles(ticks)
	runtime.ReadMemStats(&heap)
	phase.HeapAfterBytes = heap.HeapAlloc
	progress.advance(verifying)
	closeObservers(groupOfObservers)
	groupOfObservers = nil
	if err := verifyWorld(ctx, sample, config, len(ticks)); err != nil {
		return Phase{}, err
	}
	return phase, nil
}

func continueTicks(ctx context.Context, sample sampleWorld, timings *[]int64, consumerFailed <-chan struct{}, progress *phaseProgress) error {
	ticker := time.NewTicker(TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-consumerFailed:
			return nil
		case <-ticker.C:
			start := time.Now()
			result, err := sample.space.Step(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			if len(result.MotionErrors) != 0 {
				return fmt.Errorf("Runtime movement rejected: %v", result.MotionErrors[0].Err)
			}
			*timings = append(*timings, time.Since(start).Nanoseconds())
			progress.tick()
		}
	}
}

type measurementEndpoint struct {
	server    *http.Server
	transport *http.Transport
	done      chan struct{}
}

func startManagement(sample sampleWorld, payloadBytes *atomic.Uint64) (*v1.Client, func(), error) {
	backend, err := local.New(sample.kernel, "benchmark")
	if err != nil {
		return nil, nil, err
	}
	listener, err := localhttp.Listen("127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	endpoint := measurementEndpoint{
		server: &http.Server{
			Handler: localhttp.Guard(v1.Handler(backend)), MaxHeaderBytes: 8 << 10,
			ReadHeaderTimeout: time.Second, WriteTimeout: 2 * time.Second,
		},
		transport: &http.Transport{MaxConnsPerHost: 4, MaxResponseHeaderBytes: 8 << 10},
		done:      make(chan struct{}),
	}
	client, err := v1.NewClient("http://"+listener.Addr().String(), &http.Client{Timeout: 2 * time.Second,
		Transport: countingTransport{endpoint.transport, payloadBytes}})
	if err != nil {
		listener.Close()
		return nil, nil, err
	}
	go func() {
		_ = endpoint.server.Serve(listener)
		close(endpoint.done)
	}()
	return client, func() {
		_ = endpoint.server.Close()
		endpoint.transport.CloseIdleConnections()
		<-endpoint.done
	}, nil
}

type countingTransport struct {
	base    http.RoundTripper
	counter *atomic.Uint64
}

func (t countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(r)
	if err == nil {
		response.Body = countedBody{response.Body, t.counter}
	}
	return response, err
}

type countedBody struct {
	io.ReadCloser
	counter *atomic.Uint64
}

func (b countedBody) Read(data []byte) (int, error) {
	n, err := b.ReadCloser.Read(data)
	b.counter.Add(uint64(n))
	return n, err
}

func observe(ctx context.Context, client *v1.Client, config Config, interval time.Duration, progress *phaseProgress) (result viewportStats) {
	caps, err := client.Capabilities(ctx)
	if err != nil {
		result.err = err
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := captureView(ctx, client, config, caps, &result.timings); err != nil {
			if ctx.Err() == nil {
				result.err = err
			}
			return
		}
		result.views++
		progress.sample()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func loadTileBounds(first, count int) foundation.Bounds {
	width := float64(first / entitiesPerTile * tileWidth)
	height := float64(160)
	if count == 100 {
		height = 16
	}
	return foundation.Bounds{Min: foundation.Vec2{X: width}, Max: foundation.Vec2{X: width + 800, Y: height}}
}

func observationBounds(config Config) foundation.Bounds {
	if config.Layout == ClusteredLayout {
		// The cohort moves along Y. Include its full displacement at the
		// longest supported measurement duration.
		return foundation.Bounds{Max: foundation.Vec2{X: 100, Y: 104}}
	}
	return loadTileBounds(0, config.Visible)
}

func captureView(ctx context.Context, client *v1.Client, config Config, caps v1.Capabilities, timings *[]int64) error {
	for first := 0; first < config.Visible; first += entitiesPerTile {
		count := min(entitiesPerTile, config.Visible-first)
		bounds := loadTileBounds(first, count)
		clustered := config.Layout == ClusteredLayout
		if clustered {
			bounds = observationBounds(config)
			bounds.Min.X = float64(first / entitiesPerTile * 10)
			bounds.Max.X = bounds.Min.X + 10
		}
		query := v1.Query{World: caps.WorldID, Space: caps.Spaces[0].ID, Limit: v1.MaxPage, Bounds: bounds}
		matched := 0
		for {
			start := time.Now()
			page, err := client.Snapshot(ctx, query)
			if err != nil {
				return err
			}
			*timings = append(*timings, time.Since(start).Nanoseconds())
			if page.InstanceID != caps.InstanceID || page.TotalEntities == nil || *page.TotalEntities != config.Entities {
				return errors.New("Management viewport did not report the expected World")
			}
			for _, entity := range page.Entities {
				matched++
				expected := first + matched
				if clustered {
					column, row := (matched-1)%10, (matched-1)/10
					expected = row*100 + int(bounds.Min.X) + column + 1
				}
				if entity.ID != foundation.EntityID(expected) || matched > count || entity.AuthorityCell != "bench-cell" {
					return errors.New("Management viewport returned an unexpected entity or authority")
				}
			}
			if page.Next == 0 {
				break
			}
			if len(page.Entities) == 0 || page.Next != page.Entities[len(page.Entities)-1].ID || page.Next <= query.After {
				return errors.New("Management viewport cursor did not advance")
			}
			query.After = page.Next
		}
		if matched != count {
			return fmt.Errorf("observed %d entities in a tile, expected %d", matched, count)
		}
	}
	return nil
}
