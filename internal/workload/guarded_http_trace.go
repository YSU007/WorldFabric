package workload

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/protocol/mesh"
)

const maxGuardedHTTPOrdinals = 16

var guardedHTTPBounds = [...]time.Duration{
	time.Millisecond, 5 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
	100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	time.Second, 2 * time.Second, 3 * time.Second, 5 * time.Second,
}

// GuardedInputHTTP records direct POST guarded-input RoundTrips in the workload
// window. It excludes request serialization and response body processing.
type GuardedInputHTTP struct {
	// Histograms use disjoint inclusive upper bounds, followed by one overflow bucket.
	BucketUpperNS []int64                 `json:"bucket_upper_ns"`
	Routes        []GuardedInputHTTPRoute `json:"routes"`
}

type GuardedInputHTTPRoute struct {
	// Ordinal is one-based in configured ingress order then backup order. Zero
	// aggregates routes beyond the cap or absent from the configured endpoints.
	Ordinal              int                                `json:"ordinal"`
	RoundTrips           uint64                             `json:"round_trips"`
	NewConnectionWait    [len(guardedHTTPBounds) + 1]uint64 `json:"new_connection_wait"`
	ReusedConnectionWait [len(guardedHTTPBounds) + 1]uint64 `json:"reused_connection_wait"`
	Connection           GuardedInputHTTPWait               `json:"get_conn_to_got_conn"`
	FirstByte            GuardedInputHTTPWait               `json:"wrote_request_to_first_byte"`
	OtherErrors          uint64                             `json:"other_transport_errors"`
	OtherCancellations   uint64                             `json:"other_cancellations"`
	IncompleteTrace      uint64                             `json:"incomplete_trace"`
	RepeatedHooks        uint64                             `json:"repeated_hooks"`
}

type GuardedInputHTTPWait struct {
	Completed [len(guardedHTTPBounds) + 1]uint64 `json:"completed"`
	TimedOut  [len(guardedHTTPBounds) + 1]uint64 `json:"timed_out"`
	Canceled  uint64                             `json:"canceled"`
	Errors    uint64                             `json:"errors"`
}

type guardedEndpointKey struct{ scheme, host string }

type guardedHTTPRouteStats struct {
	mu sync.Mutex
	GuardedInputHTTPRoute
}

type guardedHTTPTransport struct {
	next     http.RoundTripper
	active   atomic.Bool
	ordinals map[guardedEndpointKey]int
	routes   [maxGuardedHTTPOrdinals + 1]guardedHTTPRouteStats
}

func newGuardedHTTPTransport(next http.RoundTripper, ingress, backups []string) *guardedHTTPTransport {
	t := &guardedHTTPTransport{next: next, ordinals: make(map[guardedEndpointKey]int)}
	ordinal := 0
	for _, group := range [][]string{ingress, backups} {
		for _, raw := range group {
			ordinal++
			if ordinal > maxGuardedHTTPOrdinals {
				return t
			}
			if endpoint, err := url.Parse(raw); err == nil {
				key := guardedEndpointKey{endpoint.Scheme, endpoint.Host}
				t.ordinals[key] = ordinal
			}
		}
	}
	return t
}

func (t *guardedHTTPTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if !t.active.Load() || request.Method != http.MethodPost || request.URL.Path != mesh.GuardedVelocityPath {
		return t.next.RoundTrip(request)
	}
	ordinal := t.ordinals[guardedEndpointKey{request.URL.Scheme, request.URL.Host}]
	var sample guardedHTTPTraceSample
	trace := &httptrace.ClientTrace{
		GetConn:              func(string) { sample.mark(guardGetConn, false) },
		GotConn:              func(info httptrace.GotConnInfo) { sample.mark(guardGotConn, info.Reused) },
		WroteRequest:         func(info httptrace.WroteRequestInfo) { sample.mark(guardWrote, info.Err == nil) },
		GotFirstResponseByte: func() { sample.mark(guardFirstByte, false) },
	}
	traced := request.WithContext(httptrace.WithClientTrace(request.Context(), trace))
	response, err := t.next.RoundTrip(traced)
	observation := sample.close()
	traceErr := guardedHTTPTraceError(request, observation.ended, err)
	route := &t.routes[ordinal]
	route.mu.Lock()
	route.observe(observation, traceErr)
	route.mu.Unlock()
	return response, err
}

// An HTTP client using a wrapper RoundTripper can cancel through Request.Cancel
// before its derived context fires. The transport's error for that path may be
// untyped. Use the actual cancellation signal and effective deadline to classify
// the observation, leaving the caller's original error untouched.
func guardedHTTPTraceError(request *http.Request, ended time.Time, err error) error {
	if err == nil || request.Cancel == nil || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	select {
	case <-request.Cancel:
		if request.Context().Err() == context.Canceled {
			return context.Canceled
		}
		if deadline, ok := request.Context().Deadline(); ok && !ended.Before(deadline) {
			return context.DeadlineExceeded
		}
		return context.Canceled
	default:
		return err
	}
}

func (t *guardedHTTPTransport) finish() *GuardedInputHTTP {
	t.active.Store(false)
	result := &GuardedInputHTTP{BucketUpperNS: make([]int64, len(guardedHTTPBounds)), Routes: []GuardedInputHTTPRoute{}}
	for i, bound := range guardedHTTPBounds {
		result.BucketUpperNS[i] = int64(bound)
	}
	for ordinal := range t.routes {
		route := &t.routes[ordinal]
		route.mu.Lock()
		snapshot := route.GuardedInputHTTPRoute
		route.mu.Unlock()
		if snapshot.RoundTrips > 0 {
			snapshot.Ordinal = ordinal
			result.Routes = append(result.Routes, snapshot)
		}
	}
	return result
}

type guardedHTTPHook uint8

const (
	guardGetConn guardedHTTPHook = iota
	guardGotConn
	guardWrote
	guardFirstByte
	guardHookCount
)

type guardedHTTPObservation struct {
	at                      [guardHookCount]time.Time
	order                   [guardHookCount]uint8
	ended                   time.Time
	reused, wrote, repeated bool
}

type guardedHTTPTraceSample struct {
	mu       sync.Mutex
	closed   bool
	sequence uint8
	guardedHTTPObservation
}

// net/http can repeat hooks on transparent retries. It can also invoke a
// callback concurrently or after RoundTrip returns. Ignore late callbacks
// and leave repeated observations out of stage timing instead of pairing
// times from different underlying attempts.
func (s *guardedHTTPTraceSample) mark(hook guardedHTTPHook, flag bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if !s.at[hook].IsZero() {
		s.repeated = true
		return
	}
	s.sequence++
	s.order[hook] = s.sequence
	s.at[hook] = time.Now()
	switch hook {
	case guardGotConn:
		s.reused = flag
	case guardWrote:
		s.wrote = flag
	}
}

func (s *guardedHTTPTraceSample) close() guardedHTTPObservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.ended = time.Now()
	return s.guardedHTTPObservation
}

func (r *GuardedInputHTTPRoute) observe(s guardedHTTPObservation, err error) {
	r.RoundTrips++
	if s.repeated {
		r.RepeatedHooks++
		r.observeOtherError(err)
		return
	}
	get, got, wrote, first := s.at[guardGetConn], s.at[guardGotConn], s.at[guardWrote], s.at[guardFirstByte]
	// Clock resolution can give two differently ordered callbacks the same
	// timestamp. Use the observed callback order for stage pairing.
	connected := !get.IsZero() && !got.IsZero() && s.order[guardGetConn] < s.order[guardGotConn]
	if connected {
		bucket := guardedHTTPBucket(got.Sub(get))
		r.Connection.Completed[bucket]++
		if s.reused {
			r.ReusedConnectionWait[bucket]++
		} else {
			r.NewConnectionWait[bucket]++
		}
	}
	wroteAfterConn := connected && s.wrote && s.order[guardGotConn] < s.order[guardWrote]
	received := wroteAfterConn && !first.IsZero() && s.order[guardWrote] < s.order[guardFirstByte]
	if received {
		r.FirstByte.completed(first.Sub(wrote))
	}
	if err == nil {
		if !received {
			r.IncompleteTrace++
		}
		return
	}
	switch {
	case !get.IsZero() && got.IsZero() && wrote.IsZero() && first.IsZero():
		r.Connection.failed(s.ended.Sub(get), err)
	case wroteAfterConn && first.IsZero():
		r.FirstByte.failed(s.ended.Sub(wrote), err)
	default:
		r.observeOtherError(err)
	}
}

func (r *GuardedInputHTTPRoute) observeOtherError(err error) {
	if errors.Is(err, context.Canceled) {
		r.OtherCancellations++
	} else if err != nil {
		r.OtherErrors++
	}
}

func (m *GuardedInputHTTPWait) completed(elapsed time.Duration) {
	m.Completed[guardedHTTPBucket(elapsed)]++
}

func (m *GuardedInputHTTPWait) failed(elapsed time.Duration, err error) {
	var timeout net.Error
	switch {
	case errors.Is(err, context.Canceled):
		m.Canceled++
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		m.TimedOut[guardedHTTPBucket(elapsed)]++
	default:
		m.Errors++
	}
}

func guardedHTTPBucket(elapsed time.Duration) int {
	return sort.Search(len(guardedHTTPBounds), func(i int) bool { return elapsed <= guardedHTTPBounds[i] })
}
