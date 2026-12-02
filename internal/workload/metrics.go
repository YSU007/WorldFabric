package workload

import (
	"io"
	"net/http"
	"runtime"
	"runtime/debug"
	runtimemetrics "runtime/metrics"
	"slices"
	"sync/atomic"
	"time"
)

// Percentiles contains exact nearest-rank intervals in nanoseconds.
type Percentiles struct {
	P50  int64 `json:"p50"`
	P95  int64 `json:"p95"`
	P99  int64 `json:"p99"`
	P999 int64 `json:"p99_9"`
	Max  int64 `json:"max"`
}

type Rate struct {
	Attempts            uint64  `json:"attempts"`
	Errors              uint64  `json:"errors"`
	SuccessfulPerSecond float64 `json:"successful_per_second"`
	ErrorRate           float64 `json:"error_rate"`
}

type Operation struct {
	Rate
	LatencyNS Percentiles `json:"latency_ns"`
	// ErrorClasses is present for failed MMO workload operations only.
	ErrorClasses map[string]uint64 `json:"error_classes,omitempty"`
}

type Phase struct {
	Rate
	ElapsedNS  int64                `json:"elapsed_ns"`
	Operations map[string]Operation `json:"operations"`
	FirstError string               `json:"first_error,omitempty"`
}

type series struct {
	times   []int64
	errors  uint64
	classes [operationErrorClassCount]uint64
}

type measurements struct {
	series map[string]*series
	first  error
}

func measure[T any](m *measurements, name string, operation func() (T, error)) (T, error) {
	start := time.Now()
	value, err := operation()
	m.record(name, time.Since(start), err)
	return value, err
}

func (m *measurements) record(name string, elapsed time.Duration, err error) {
	m.recordOutcome(name, elapsed, err, unclassifiedOperationError)
}

func (m *measurements) recordMMO(name string, outcome mmoOperation) {
	m.recordOutcome(name, outcome.elapsed, outcome.err, outcome.errorClass)
}

func (m *measurements) recordOutcome(name string, elapsed time.Duration, err error, class operationErrorClass) {
	if m.series == nil {
		m.series = make(map[string]*series)
	}
	values := m.series[name]
	if values == nil {
		values = &series{}
		m.series[name] = values
	}
	values.times = append(values.times, int64(elapsed))
	if err != nil {
		values.errors++
		if class != unclassifiedOperationError {
			values.classes[class]++
		}
		if m.first == nil {
			m.first = err
		}
	}
}

func (m *measurements) finish(elapsed time.Duration) Phase {
	p := Phase{ElapsedNS: int64(elapsed), Operations: make(map[string]Operation, len(m.series))}
	if m.first != nil {
		p.FirstError = m.first.Error()
	}
	for name, values := range m.series {
		slices.Sort(values.times)
		op := Operation{Rate: rate(uint64(len(values.times)), values.errors, elapsed), LatencyNS: percentiles(values.times)}
		for class, count := range values.classes {
			if count != 0 {
				if op.ErrorClasses == nil {
					op.ErrorClasses = make(map[string]uint64)
				}
				op.ErrorClasses[operationErrorNames[class]] = count
			}
		}
		p.Operations[name] = op
		p.Attempts += op.Attempts
		p.Errors += op.Errors
	}
	p.Rate = rate(p.Attempts, p.Errors, elapsed)
	return p
}

func rate(total, failures uint64, elapsed time.Duration) Rate {
	r := Rate{Attempts: total, Errors: failures}
	if total > 0 {
		r.ErrorRate = float64(failures) / float64(total)
	}
	if elapsed > 0 {
		r.SuccessfulPerSecond = float64(total-failures) / elapsed.Seconds()
	}
	return r
}

func percentiles(sorted []int64) Percentiles {
	if len(sorted) == 0 {
		return Percentiles{}
	}
	return Percentiles{
		P50: nearestRank(sorted, 500), P95: nearestRank(sorted, 950), P99: nearestRank(sorted, 990),
		P999: nearestRank(sorted, 999), Max: sorted[len(sorted)-1],
	}
}

func nearestRank(sorted []int64, perThousand int64) int64 {
	const denominator = 1000
	rank := (int64(len(sorted))*perThousand + denominator - 1) / denominator
	return sorted[rank-1]
}

type runtimeRead struct {
	memory runtime.MemStats
	cpu    float64
}

// RuntimeMetrics covers the bot process over the workload phase, including its
// in-process world when the local runtime is selected.
type RuntimeMetrics struct {
	HeapAllocBytes   uint64  `json:"heap_alloc_bytes"`
	HeapInUseBytes   uint64  `json:"heap_in_use_bytes"`
	AllocatedBytes   uint64  `json:"allocated_bytes"`
	Allocations      uint64  `json:"allocations"`
	GCCycles         uint32  `json:"gc_cycles"`
	GCPauseNS        uint64  `json:"gc_pause_ns"`
	GoUserCPUSeconds float64 `json:"go_user_cpu_seconds"`
}

func snapshotRuntime() runtimeRead {
	var result runtimeRead
	runtime.ReadMemStats(&result.memory)
	sample := []runtimemetrics.Sample{{Name: "/cpu/classes/user:cpu-seconds"}}
	runtimemetrics.Read(sample)
	if sample[0].Value.Kind() == runtimemetrics.KindFloat64 {
		result.cpu = sample[0].Value.Float64()
	}
	return result
}

func runtimeDelta(before, after runtimeRead) RuntimeMetrics {
	a, b := after.memory, before.memory
	return RuntimeMetrics{HeapAllocBytes: a.HeapAlloc, HeapInUseBytes: a.HeapInuse,
		AllocatedBytes: a.TotalAlloc - b.TotalAlloc, Allocations: a.Mallocs - b.Mallocs,
		GCCycles: a.NumGC - b.NumGC, GCPauseNS: a.PauseTotalNs - b.PauseTotalNs,
		GoUserCPUSeconds: max(0, after.cpu-before.cpu)}
}

func gitBuild() (string, bool) {
	var revision string
	var modified bool
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				revision = setting.Value
			case "vcs.modified":
				modified = setting.Value == "true"
			}
		}
	}
	return revision, modified
}

// HTTPMetrics counts payload bytes read by the bot or its HTTP transport.
// Worker-to-worker traffic and HTTP protocol overhead are outside this scope.
type HTTPMetrics struct {
	Requests              uint64  `json:"requests"`
	RequestPayloadBytes   uint64  `json:"request_payload_bytes"`
	ResponsePayloadBytes  uint64  `json:"response_payload_bytes"`
	PayloadBytesPerSecond float64 `json:"payload_bytes_per_second"`
}

type countedHTTP struct {
	transport                http.RoundTripper
	requests, sent, received atomic.Uint64
}

func (t *countedHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	t.requests.Add(1)
	if req.Body != nil {
		wrapped := new(http.Request)
		*wrapped = *req
		wrapped.Body = &countedBody{ReadCloser: req.Body, count: &t.sent}
		if req.GetBody != nil {
			wrapped.GetBody = func() (io.ReadCloser, error) {
				body, err := req.GetBody()
				if err != nil {
					return nil, err
				}
				return &countedBody{ReadCloser: body, count: &t.sent}, nil
			}
		}
		response, err := t.transport.RoundTrip(wrapped)
		return t.countResponse(response, err)
	}
	return t.countResponse(t.transport.RoundTrip(req))
}

func (t *countedHTTP) countResponse(response *http.Response, err error) (*http.Response, error) {
	if err == nil {
		response.Body = &countedBody{ReadCloser: response.Body, count: &t.received}
	}
	return response, err
}

type countedBody struct {
	io.ReadCloser
	count *atomic.Uint64
}

func (b *countedBody) Read(dst []byte) (int, error) {
	n, err := b.ReadCloser.Read(dst)
	b.count.Add(uint64(n))
	return n, err
}

func (t *countedHTTP) snapshot() HTTPMetrics {
	return HTTPMetrics{Requests: t.requests.Load(), RequestPayloadBytes: t.sent.Load(), ResponsePayloadBytes: t.received.Load()}
}

func (a HTTPMetrics) subtract(b HTTPMetrics, elapsed time.Duration) HTTPMetrics {
	diff := HTTPMetrics{Requests: a.Requests - b.Requests, RequestPayloadBytes: a.RequestPayloadBytes - b.RequestPayloadBytes,
		ResponsePayloadBytes: a.ResponsePayloadBytes - b.ResponsePayloadBytes}
	if elapsed > 0 {
		diff.PayloadBytesPerSecond = float64(diff.RequestPayloadBytes+diff.ResponsePayloadBytes) / elapsed.Seconds()
	}
	return diff
}
