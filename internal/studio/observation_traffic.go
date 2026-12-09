package studio

import (
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const (
	maxObservationTrafficScopes = 16
	detailTrafficBytes          = "studio.observation.detail.payload_bytes"
	tileTrafficBytes            = "studio.observation.tiles.payload_bytes"
	detailActiveStreams         = "studio.observation.detail.open"
	tileActiveStreams           = "studio.observation.tiles.open"
	detailCancelledReads        = "studio.observation.detail.cancelled_reads"
	tileCancelledReads          = "studio.observation.tiles.cancelled_reads"
	tileQueryDuration           = "studio.observation.tiles.query_duration"
)

var tileDurationBounds = [...]time.Duration{
	time.Millisecond, 5 * time.Millisecond, 20 * time.Millisecond, 100 * time.Millisecond,
	500 * time.Millisecond, time.Second, 3 * time.Second, 10 * time.Second,
}

type tileQueryHistogram struct {
	count uint64
	bins  [len(tileDurationBounds) + 1]uint64
	last  time.Time
}

type trafficScope struct {
	instance string
	world    foundation.WorldID
	space    foundation.SpaceID
}

type trafficStream struct {
	active    uint64
	cancelled uint64
	observed  bool
	bytes     atomic.Uint64
}

type trafficWindow struct {
	detail  trafficStream
	tiles   trafficStream
	queries tileQueryHistogram
	idleAt  time.Time
}

type observationTraffic struct {
	mu      sync.Mutex
	windows map[trafficScope]*trafficWindow
}

// open records a stream only after the first authorized data frame is
// accepted by the writer. Active scopes are retained until the streams close.
func (m *observationTraffic) open(scope trafficScope, tiles bool) *trafficStream {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.windowLocked(scope)
	if entry == nil {
		return nil
	}
	stream := &entry.detail
	if tiles {
		stream = &entry.tiles
	}
	stream.active++
	stream.observed = true
	return stream
}

func (m *observationTraffic) windowLocked(scope trafficScope) *trafficWindow {
	if m.windows == nil {
		m.windows = make(map[trafficScope]*trafficWindow)
	}
	entry := m.windows[scope]
	if entry == nil {
		if len(m.windows) == maxObservationTrafficScopes {
			var oldest trafficScope
			var idleAt time.Time
			for scope, window := range m.windows {
				if window.detail.active == 0 && window.tiles.active == 0 &&
					(idleAt.IsZero() || window.idleAt.Before(idleAt)) {
					oldest, idleAt = scope, window.idleAt
				}
			}
			if idleAt.IsZero() {
				return nil
			}
			delete(m.windows, oldest)
		}
		entry = &trafficWindow{}
		m.windows[scope] = entry
	}
	return entry
}

func (m *observationTraffic) measureTileQuery(scope trafficScope, started time.Time) {
	at := time.Now()
	elapsed := at.Sub(started)
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.windowLocked(scope)
	if entry == nil {
		return
	}
	if entry.detail.active == 0 && entry.tiles.active == 0 {
		entry.idleAt = at
	}
	index := 0
	for index < len(tileDurationBounds) && elapsed >= tileDurationBounds[index] {
		index++
	}
	entry.queries.bins[index]++
	entry.queries.count++
	entry.queries.last = at.UTC()
}

func (m *observationTraffic) close(scope trafficScope, stream *trafficStream) {
	if stream == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	stream.active--
	entry := m.windows[scope]
	if entry.detail.active == 0 && entry.tiles.active == 0 {
		entry.idleAt = time.Now()
	}
}

// cancelledRead records aborted reads within an already observed, authorized scope.
func (m *observationTraffic) cancelledRead(scope trafficScope, tiles bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry := m.windows[scope]; entry != nil {
		stream := &entry.detail
		if tiles {
			stream = &entry.tiles
		}
		if stream.observed {
			stream.cancelled++
		}
	}
}

func (m *observationTraffic) appendMetrics(key metricScope, metrics []v1.Metric) []v1.Metric {
	scope := trafficScope{instance: key.instance, world: key.world, space: key.space}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.windows[scope]
	if entry == nil {
		return metrics
	}
	at := time.Now().UTC()
	metric := func(name, unit, kind string, value uint64) v1.Metric {
		return v1.Metric{Name: name, Unit: unit, Type: kind, Value: strconv.FormatUint(value, 10),
			Scope: string(scope.space), Source: "studio.server", SampledAt: at, InstanceID: scope.instance}
	}
	if entry.detail.observed {
		metrics = append(metrics, metric(detailTrafficBytes, "byte", "counter", entry.detail.bytes.Load()),
			metric(detailActiveStreams, "subscription", "gauge", entry.detail.active),
			metric(detailCancelledReads, "query", "counter", entry.detail.cancelled))
	}
	if entry.tiles.observed {
		metrics = append(metrics, metric(tileTrafficBytes, "byte", "counter", entry.tiles.bytes.Load()),
			metric(tileActiveStreams, "subscription", "gauge", entry.tiles.active),
			metric(tileCancelledReads, "query", "counter", entry.tiles.cancelled))
	}
	if queries := &entry.queries; queries.count != 0 {
		histogram := metric(tileQueryDuration, "millisecond", "histogram", queries.count)
		histogram.SampledAt = queries.last
		histogram.Buckets = make([]v1.MetricBucket, 0, len(queries.bins))
		from := "0"
		for index, count := range queries.bins {
			to := "+Inf"
			if index < len(tileDurationBounds) {
				to = strconv.FormatInt(tileDurationBounds[index].Milliseconds(), 10)
			}
			histogram.Buckets = append(histogram.Buckets, v1.MetricBucket{From: from, To: to, Count: strconv.FormatUint(count, 10)})
			from = to
		}
		metrics = append(metrics, histogram)
	}
	return metrics
}

type tileTrafficWriter struct {
	http.ResponseWriter
	meter  *observationTraffic
	scope  trafficScope
	stream *trafficStream
}

func (w *tileTrafficWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *tileTrafficWriter) Write(payload []byte) (int, error) {
	n, err := w.ResponseWriter.Write(payload)
	// Errors before the first validated frame use application/json.
	if n > 0 && w.Header().Get("Content-Type") == "application/x-ndjson" {
		if w.stream == nil {
			w.stream = w.meter.open(w.scope, true)
		}
		if w.stream != nil {
			w.stream.bytes.Add(uint64(n))
		}
	}
	return n, err
}

// instrumentTileQuery records a completed JSON page, including scope
// resolution, the upstream read and encoding through Studio's writer.
func (s *Server) instrumentTileQuery(read http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		writer := &tileQueryWriter{ResponseWriter: w, status: http.StatusOK}
		read(writer, r)
		if writer.status != http.StatusOK || !writer.wroteBody || writer.failed || r.Context().Err() != nil {
			return
		}
		values := r.URL.Query()
		world, space, err := v1.ParseScope(values)
		if err == nil {
			s.telemetry.traffic.measureTileQuery(trafficScope{instance: values.Get("instance"), world: world, space: space}, started)
		}
	}
}

type tileQueryWriter struct {
	http.ResponseWriter
	status    int
	wroteBody bool
	failed    bool
}

func (w *tileQueryWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *tileQueryWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *tileQueryWriter) Write(payload []byte) (int, error) {
	n, err := w.ResponseWriter.Write(payload)
	w.wroteBody = w.wroteBody || n > 0
	w.failed = w.failed || err != nil || n != len(payload)
	return n, err
}
