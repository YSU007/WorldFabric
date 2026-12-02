package meshnode

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStandbyProbeRequiresContinuousFailuresWithinOneObservation(t *testing.T) {
	const grace = 750 * time.Millisecond
	start := time.Now()
	source := authority.LeasedMemberObservation{Member: mesh.Member{Node: "primary", Incarnation: "boot-1"}}
	replacement := authority.LeasedMemberObservation{Member: mesh.Member{Node: "primary", Incarnation: "boot-2"}}
	var probe standbyProbe
	for round := range 5 {
		got := probe.recordFailure(1, source, start.Add(time.Duration(round)*200*time.Millisecond), grace)
		if got != (round == 4) {
			t.Fatalf("round %d: suspicious=%t", round, got)
		}
	}
	if probe.recordFailure(1, replacement, start.Add(time.Second), grace) ||
		probe.recordFailure(2, replacement, start.Add(1200*time.Millisecond), grace) ||
		probe.recordFailure(2, replacement, start.Add(2*time.Second), grace) {
		t.Fatal("member changes, topology changes and probe gaps must restart the sequence")
	}
	if probe.failures != 1 {
		t.Fatalf("failures after gap = %d", probe.failures)
	}
	probe.resetFailures() // A reachable response or cancellation clears the proof.
	if probe.recordFailure(2, replacement, start.Add(2100*time.Millisecond), grace) || probe.failures != 1 {
		t.Fatal("reset retained a prior failure")
	}
}

func TestStandbyProbeKeepsExactOriginAndSendsNoCredentials(t *testing.T) {
	redirected := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	proxied := make(chan struct{}, 1)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxied <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer proxy.Close()
	request := make(chan *http.Request, 1)
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request <- r
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	u, err := url.Parse(source.URL)
	if err != nil {
		t.Fatal(err)
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	jar.SetCookies(u, []*http.Cookie{{Name: "secret", Value: "auth"}})
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxyURL.User = url.UserPassword("proxy", "secret")
	probe := newStandbyProbe(&http.Client{
		Jar: jar, Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
	})
	defer probe.client.CloseIdleConnections()
	if probe.sourceUnreachable(context.Background(), source.URL+"/") {
		t.Fatal("HTTP redirect was mistaken for a transport failure")
	}
	select {
	case r := <-request:
		if r.Method != http.MethodGet || r.URL.Path != "/healthz" ||
			r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			t.Fatalf("unexpected health request: %s %s %v", r.Method, r.URL.Path, r.Header)
		}
	default:
		t.Fatal("configured origin did not receive the health request")
	}
	select {
	case <-redirected:
		t.Fatal("followed the health redirect")
	case <-proxied:
		t.Fatal("accessed proxy instead of using a direct probe")
	default:
	}
}

func TestStandbyProbeTransportClassification(t *testing.T) {
	for _, tc := range []struct {
		err      error
		timedOut bool
		want     bool
	}{
		{syscall.ECONNREFUSED, false, true},
		{syscall.ECONNRESET, false, true},
		{io.EOF, false, true},
		{context.DeadlineExceeded, true, true},
		{context.DeadlineExceeded, false, false},
		{context.Canceled, true, false},
		{&net.DNSError{IsTimeout: true}, true, false},
		{&net.OpError{Op: "proxyconnect", Err: syscall.ECONNREFUSED}, false, false},
		{syscall.EADDRINUSE, false, false},
		{errors.New("certificate failed"), true, false},
	} {
		if got := isStandbyTransportFailure(tc.err, tc.timedOut); got != tc.want {
			t.Errorf("%T (%v) network timeout=%t: suspicious=%t, want %t", tc.err, tc.err, tc.timedOut, got, tc.want)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	probe := newStandbyProbe(&http.Client{Transport: readyTransport(func(*http.Request) (*http.Response, error) {
		t.Error("attempted an HTTP request after parent cancellation")
		return nil, syscall.ECONNREFUSED
	})})
	if probe.sourceUnreachable(ctx, "http://source.test") {
		t.Fatal("parent cancellation counted as a source failure")
	}
}

func TestEarlyFenceSelfCheckRequiresConfirmedMembershipLoss(t *testing.T) {
	backend := &leaseLifecycleStore{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, backend)
	node.config.StandbyFailureProbeGrace = time.Second
	node.config.Assignments = []mesh.Assignment{{Node: node.member.Node, Cell: node.member.Cell}}
	node.config.Standby = []mesh.Standby{{Node: "spare", Cell: node.member.Cell}}
	backend.memberReads = make(chan leaseMemberRead)
	kv, err := authoritykv.NewEtcd([]string{"http://lease.test"}, &http.Client{
		Transport: readyTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/v3/lease/keepalive" {
				t.Errorf("unexpected lease request %s", r.URL.Path)
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
				`{"result":{"header":{"revision":"1"},"ID":"42","TTL":"3"}}`))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	node.membership = &leaseMembership{kv: kv, lease: authoritykv.Lease{ID: 42}, interval: 50 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- node.runMembership(ctx) }()
	next := func() leaseMemberRead {
		t.Helper()
		select {
		case read := <-backend.memberReads:
			return read
		case err := <-done:
			t.Fatalf("membership stopped before confirmed loss: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return leaseMemberRead{}
	}
	next().resume <- nil
	next().resume <- authoritykv.ErrUnavailable
	lost := next()
	ok, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: lost.key, Delete: true}})
	if err != nil || !ok {
		t.Fatalf("delete source member: %t %v", ok, err)
	}
	lost.resume <- nil
	select {
	case err := <-done:
		if !errors.Is(err, authoritykv.ErrLeaseExpired) {
			t.Fatalf("membership exit after fence = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("renewable but fenced source kept running")
	}
}
