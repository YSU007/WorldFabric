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
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/processusage"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

type viewportStats struct {
	timings      []int64
	views        int
	bytes        uint64
	snapshots    int
	deltas       int
	replacements int
	err          error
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
	var debugObserver *world.DebugObserver
	var managedObserver *local.Backend
	if mode == RuntimeManagedDebugObservation {
		managedObserver, err = local.NewWithDebugObserverControl(ctx, sample.kernel, local.ProfileOptions{Name: "benchmark"})
		if err != nil {
			return Phase{}, err
		}
	} else if config.debugObserver {
		debugObserver, err = configuredLoadObserver(ctx, sample, config)
		if err != nil {
			return Phase{}, err
		}
		defer debugObserver.Close()
	}
	phase := Phase{Mode: mode, SetupNS: time.Since(start).Nanoseconds(), SpatialTileDepth: config.spatialTiles}
	combined := mode == StudioCombinedObservation
	streamingTiles := mode == StudioTileStream || combined
	streamingDetails := mode == StudioStream || combined
	reconfiguring := mode == RuntimeDebugConfiguration || combined
	tiles := mode == ManagementTiles || mode == StudioTiles || streamingTiles
	var client *v1.Client
	var bodyBytes atomic.Uint64
	if mode != RuntimeOnly && mode != RuntimeSpatial && (!config.debugObserver || combined) {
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
	if mode == StudioIdle || streamingDetails || mode == StudioTiles || streamingTiles {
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
	var heapBefore, heapAfter runtime.MemStats
	runtime.ReadMemStats(&heapBefore)
	phase.HeapBeforeBytes = heapBefore.HeapAlloc
	progress.advance(measuring)
	window, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	ticks := make([]int64, 0, int(duration/TickInterval))
	var lag []int64
	var schedLag *[]int64
	var beforeOS processusage.Sample
	var beforeOK bool
	if config.aggregatePhases || config.observerPhases || config.managedObserverPhase {
		lag = make([]int64, 0, cap(ticks))
		schedLag = &lag
		phase.Process = &ProcessPhase{GoroutinesBefore: runtime.NumGoroutine()}
		beforeOS, beforeOK = processusage.Self()
	}
	start = time.Now()
	var group sync.WaitGroup
	type sampleResult struct {
		viewportStats
		tile bool
	}
	stats := make(chan sampleResult, config.Consumers*2)
	consumerFailed := make(chan struct{}, 1)
	failConsumer := func() {
		select {
		case consumerFailed <- struct{}{}:
		default:
		}
	}
	var readTiles func(context.Context, v1.TileQuery) (v1.SpatialTilePage, error)
	var tileStream aggregateStreamClient
	if tiles {
		switch mode {
		case StudioTileStream, StudioCombinedObservation:
			var ok bool
			tileStream, ok = stream.(aggregateStreamClient)
			if !ok {
				return Phase{}, errors.New("Studio does not support benchmark tile streams")
			}
		case StudioTiles:
			reader, ok := stream.(aggregateClient)
			if !ok {
				return Phase{}, errors.New("Studio does not support benchmark tile reads")
			}
			readTiles = func(ctx context.Context, query v1.TileQuery) (v1.SpatialTilePage, error) {
				return reader.SpatialTiles(ctx, capabilities, query)
			}
		default:
			capabilities, err = client.Capabilities(ctx)
			if err != nil {
				return Phase{}, err
			}
			readTiles = client.WithInstance(capabilities.InstanceID).SpatialTiles
		}
	}
	startConsumers := func(tile bool, observe func() viewportStats) {
		for range config.Consumers {
			group.Add(1)
			go func() {
				defer group.Done()
				result := observe()
				stats <- sampleResult{viewportStats: result, tile: tile}
				if result.err != nil {
					failConsumer()
				}
			}()
		}
	}
	switch {
	case streamingTiles:
		startConsumers(true, func() viewportStats { return observeTileStream(window, tileStream, capabilities, config, progress) })
	case tiles:
		startConsumers(true, func() viewportStats {
			return observeTiles(window, readTiles, capabilities, config, snapshotInterval, progress)
		})
	case mode == ManagementLive:
		startConsumers(false, func() viewportStats { return observe(window, client, config, snapshotInterval, progress) })
	}
	if streamingDetails {
		startConsumers(false, func() viewportStats {
			if combined {
				return observeViewportChanges(window, stream, config, capabilities, snapshotInterval, progress)
			}
			return observeStream(window, stream, config, capabilities, observationBounds(config), progress)
		})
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
	var debugWork DebugObserverWork
	var debugErr error
	if debugObserver != nil || managedObserver != nil {
		group.Add(1)
		go func() {
			defer group.Done()
			if managedObserver != nil {
				debugWork, debugErr = observeManagedDebugLease(window, managedObserver, config)
			} else {
				debugWork, debugErr = observeDebugConfiguration(window, debugObserver, snapshotInterval, reconfiguring)
			}
			if debugErr != nil {
				failConsumer()
			}
		}()
	}
	err = continueTicks(window, sample, &ticks, schedLag, consumerFailed, progress)
	phase.ElapsedNS = time.Since(start).Nanoseconds()
	if stats := phase.Process; stats != nil {
		afterOS, afterOK := processusage.Self()
		if beforeOK && afterOK && afterOS.UserNS >= beforeOS.UserNS && afterOS.SystemNS >= beforeOS.SystemNS {
			cpu := (afterOS.UserNS - beforeOS.UserNS) + (afterOS.SystemNS - beforeOS.SystemNS)
			stats.CPUTimeNS = &cpu
			stats.LifetimePeakRSS = afterOS.PeakRSSBytes
		}
		stats.GoroutinesAfter = runtime.NumGoroutine()
		runtime.ReadMemStats(&heapAfter)
		stats.AllocatedBytes = heapAfter.TotalAlloc - heapBefore.TotalAlloc
		stats.Allocations = heapAfter.Mallocs - heapBefore.Mallocs
		phase.HeapAfterBytes = heapAfter.HeapAlloc
		latency := percentiles(lag)
		phase.TickSchedulingLag = &latency
	}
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
	if debugObserver != nil || managedObserver != nil {
		if debugErr != nil {
			return Phase{}, debugErr
		}
		if debugWork.Samples == 0 || reconfiguring && (debugWork.Updates < 2 || debugWork.Enters == 0 || debugWork.Leaves == 0) {
			return Phase{}, errors.New("Debug Observer load did not produce the required validated samples and configuration changes")
		}
		phase.DebugObserver = &debugWork
		if debugObserver != nil {
			debugObserver.Close()
		}
	}
	if len(groupOfObservers) != 0 {
		if observerWork.Pulls < len(groupOfObservers) || observerWork.Enters < len(groupOfObservers) {
			return Phase{}, errors.New("Runtime did not produce all observer baselines")
		}
		phase.RuntimeObservers = &observerWork
	}

	var viewStats, tileStats viewportStats
	for result := range stats {
		if result.err != nil {
			return Phase{}, result.err
		}
		if result.views == 0 || (combined && !result.tile && result.replacements == 0) {
			return Phase{}, errors.New("an observer completed no validated samples or viewport replacements")
		}
		target := &viewStats
		if result.tile {
			target = &tileStats
		}
		target.merge(result.viewportStats)
	}
	phase.ViewSamples, phase.TileSamples = viewStats.views, tileStats.views
	if mode == ManagementLive || streamingDetails || tiles {
		retained := config.Visible
		if tiles {
			retained = config.Entities
		}
		phase.ObservedEntities = &retained
		bytes := bodyBytes.Load()
		phase.JSONBodyBytes = &bytes
	}
	if streamingTiles {
		phase.TileStream = &TileStreamMeasurement{PayloadBytes: tileStats.bytes,
			PayloadBytesPerSecond: tileStats.bytes * uint64(time.Second) / uint64(phase.ElapsedNS),
			Snapshots:             tileStats.snapshots, Deltas: tileStats.deltas, SampleLag: percentiles(tileStats.timings)}
	}
	if streamingDetails {
		latency := percentiles(viewStats.timings)
		phase.StreamBytes, phase.StreamLag = &viewStats.bytes, &latency
		phase.StreamSnapshots, phase.StreamDeltas = viewStats.snapshots, viewStats.deltas
		phase.ViewportReplacements = viewStats.replacements
		throughput := viewStats.bytes * uint64(time.Second) / uint64(phase.ElapsedNS)
		phase.StreamBytesPerSecond = &throughput
	}
	if mode == ManagementLive || tiles && !streamingTiles {
		latency := percentiles(append(viewStats.timings, tileStats.timings...))
		phase.PageRequests, phase.ManagementLatency = latency.Samples, &latency
	}
	phase.EngineTicks, phase.TickLatency = len(ticks), percentiles(ticks)
	if phase.Process == nil {
		runtime.ReadMemStats(&heapAfter)
		phase.HeapAfterBytes = heapAfter.HeapAlloc
	}
	progress.advance(verifying)
	closeObservers(groupOfObservers)
	groupOfObservers = nil
	if err := verifyWorld(ctx, sample, config, len(ticks)); err != nil {
		return Phase{}, err
	}
	return phase, nil
}

func continueTicks(ctx context.Context, sample sampleWorld, timings, lag *[]int64, consumerFailed <-chan struct{}, progress *phaseProgress) error {
	ticker := time.NewTicker(TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-consumerFailed:
			return nil
		case scheduled := <-ticker.C:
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
			if lag != nil {
				*lag = append(*lag, max(0, start.Sub(scheduled).Nanoseconds()))
			}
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

func observeTiles(ctx context.Context, read func(context.Context, v1.TileQuery) (v1.SpatialTilePage, error),
	caps v1.Capabilities, config Config, interval time.Duration, progress *phaseProgress,
) (result viewportStats) {
	query, err := aggregateQuery(caps)
	if err != nil {
		result.err = err
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		start := time.Now()
		page, err := read(ctx, query)
		if err != nil {
			if ctx.Err() == nil {
				result.err = err
			}
			return
		}
		if !validAggregate(page, query, caps, config) {
			result.err = errors.New("aggregate observation did not match the loaded world and complete tile window")
			return
		}
		result.views++
		result.timings = append(result.timings, time.Since(start).Nanoseconds())
		progress.sample()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func aggregateQuery(caps v1.Capabilities) (v1.TileQuery, error) {
	if len(caps.Spaces) != 1 || caps.Spaces[0].SpatialTileDepth < 4 {
		return v1.TileQuery{}, errors.New("Runtime did not expose the benchmark's full-world tile level")
	}
	return v1.TileQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Level: 4, Width: 16, Height: 16}, nil
}

func validAggregate(page v1.SpatialTilePage, q v1.TileQuery, caps v1.Capabilities, c Config) bool {
	return page.Matches(q, caps.InstanceID) && page.Consistency == v1.TileConsistencySpace &&
		page.LogicalCount == uint64(c.Entities) && page.WorldBounds == caps.Spaces[0].Bounds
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
