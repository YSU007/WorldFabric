package workload

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/protocol/mesh"
)

func TestGuardedHTTPTraceSeparatesPoolWaitAndConnectionReuse(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	started, release, warmWritten := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var direct atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == mesh.GuardedVelocityPath {
			ready := warmWritten
			if direct.Add(1) == 1 {
				close(started)
				ready = release
			}
			select {
			case <-ready:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()
	defer unblock()
	primary := mesh.NewHTTPClient()
	primary.Transport.(*http.Transport).MaxConnsPerHost = 1
	probe := newGuardedHTTPTransport(primary.Transport, []string{srv.URL}, nil)
	primary.Transport = &countedHTTP{transport: probe}
	probe.active.Store(true)
	finished := make(chan error, 1)
	go func() {
		finished <- mesh.Call(ctx, primary, srv.URL, mesh.GuardedVelocityPath, "fixture", mesh.Empty{}, nil)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first request did not hold the only connection")
	}
	short := &http.Client{Transport: primary.Transport, Timeout: 100 * time.Millisecond}
	if err := mesh.Call(ctx, short, srv.URL, mesh.GuardedVelocityPath, "fixture", mesh.Empty{}, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked pool returned %v", err)
	}
	unblock()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	warmReady := sync.OnceFunc(func() { close(warmWritten) })
	warm := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
		if info.Err == nil {
			warmReady()
		}
	}})
	if err := mesh.Call(warm, primary, srv.URL, mesh.GuardedVelocityPath, "fixture", mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := mesh.Call(ctx, primary, srv.URL, mesh.RoutedGuardedVelocityPath, "fixture", mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	routes := probe.finish().Routes
	if len(routes) != 1 || routes[0].Ordinal != 1 || routes[0].RoundTrips != 3 {
		t.Fatalf("unexpected routes: %+v", routes)
	}
	route := routes[0]
	if guardedHTTPBucketCount(route.Connection.Completed) != 2 || guardedHTTPBucketCount(route.Connection.TimedOut) != 1 ||
		guardedHTTPBucketCount(route.NewConnectionWait) != 1 || guardedHTTPBucketCount(route.ReusedConnectionWait) != 1 ||
		guardedHTTPBucketCount(route.FirstByte.Completed) != 2 || guardedHTTPBucketCount(route.FirstByte.TimedOut) != 0 ||
		route.IncompleteTrace != 0 {
		t.Fatalf("unexpected pool or first-byte outcomes: %+v", route)
	}
}

func TestGuardedHTTPTraceSeparatesPostWriteTimeoutAndCancellation(t *testing.T) {
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer srv.Close()
	defer close(done)
	base := mesh.NewHTTPClient()
	probe := newGuardedHTTPTransport(base.Transport, []string{srv.URL}, nil)
	base.Transport = &countedHTTP{transport: probe}
	probe.active.Store(true)
	short := &http.Client{Transport: base.Transport, Timeout: 100 * time.Millisecond}
	if err := mesh.Call(context.Background(), short, srv.URL, mesh.GuardedVelocityPath, "fixture", mesh.Empty{}, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unresponsive Worker returned %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
		if info.Err == nil {
			cancel()
		}
	}})
	if err := mesh.Call(ctx, base, srv.URL, mesh.GuardedVelocityPath, "fixture", mesh.Empty{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("post-write cancellation returned %v", err)
	}
	alreadyCanceled, stopEarly := context.WithCancel(context.Background())
	stopEarly()
	if err := mesh.Call(alreadyCanceled, base, srv.URL, mesh.GuardedVelocityPath, "fixture", mesh.Empty{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-transport cancellation returned %v", err)
	}
	route := probe.finish().Routes[0]
	if route.RoundTrips != 3 || guardedHTTPBucketCount(route.Connection.Completed) != 2 ||
		guardedHTTPBucketCount(route.Connection.TimedOut) != 0 || guardedHTTPBucketCount(route.FirstByte.TimedOut) != 1 ||
		route.FirstByte.Canceled != 1 || route.OtherCancellations != 1 || guardedHTTPBucketCount(route.FirstByte.Completed) != 0 {
		t.Fatalf("unexpected post-write outcomes: %+v", route)
	}
}

func TestGuardedHTTPTraceRejectsUnpairedHooks(t *testing.T) {
	var early, retried guardedHTTPTraceSample
	early.mark(guardGetConn, false)
	early.mark(guardGotConn, true)
	early.mark(guardFirstByte, false)
	early.mark(guardWrote, true)
	observation := early.close()
	// Fast callbacks may report the same clock instant. Callback order
	// still shows that the response byte arrived before the write hook.
	observation.at[guardWrote] = observation.at[guardFirstByte]
	early.mark(guardGetConn, false)
	if early.repeated {
		t.Fatal("late hook changed a finished trace")
	}
	retried.mark(guardGetConn, false)
	retried.mark(guardGotConn, true)
	retried.mark(guardGetConn, false)
	var route GuardedInputHTTPRoute
	route.observe(observation, nil)
	route.observe(retried.close(), context.DeadlineExceeded)
	if route.RoundTrips != 2 || route.IncompleteTrace != 1 || route.RepeatedHooks != 1 ||
		guardedHTTPBucketCount(route.Connection.Completed) != 1 || guardedHTTPBucketCount(route.FirstByte.Completed) != 0 ||
		guardedHTTPBucketCount(route.Connection.TimedOut) != 0 {
		t.Fatalf("ambiguous observations attributed to a timed stage: %+v", route)
	}
}

func guardedHTTPBucketCount(buckets [len(guardedHTTPBounds) + 1]uint64) uint64 {
	var n uint64
	for _, count := range buckets {
		n += count
	}
	return n
}
