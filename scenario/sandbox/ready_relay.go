package sandbox

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"sync/atomic"
	"time"
)

const (
	authorityReadyRPC = "/internal/v2/ready"
	peerCommandRPC    = "/internal/v2/command"
	commandDelay      = 120 * time.Millisecond
)

type commandLinkMode uint32

const (
	linkOnline commandLinkMode = iota
	linkDelayed
	linkInterrupted
)

// readyRelay holds one accepted Ready response over the managed East link.
// Its listener and destination are both created by this Sandbox.
type readyRelay struct {
	origin      string
	armed       atomic.Bool
	reached     chan time.Time
	release     chan struct{}
	server      *http.Server
	done        chan struct{}
	commandMode atomic.Uint32
	delayed     atomic.Uint64
	interrupted atomic.Uint64
}

func (c *cluster) startReadyRelay() error {
	address, err := netip.ParseAddrPort(c.east.gameAddr)
	if err != nil || address.Addr() != netip.MustParseAddr("127.0.0.1") {
		return errors.New("sandbox relay requires its managed loopback Worker")
	}
	listener, err := net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		return err
	}
	relay := &readyRelay{origin: "http://" + listener.Addr().String(), reached: make(chan time.Time, 1),
		release: make(chan struct{}), done: make(chan struct{})}
	target := &url.URL{Scheme: "http", Host: address.String()}
	proxy := &httputil.ReverseProxy{
		Transport: c.transport,
		Rewrite: func(request *httputil.ProxyRequest) {
			request.SetURL(target)
		},
		ModifyResponse: func(response *http.Response) error {
			if response.Request.Method != http.MethodPost || response.Request.URL.Path != authorityReadyRPC ||
				response.StatusCode != http.StatusOK || !relay.armed.CompareAndSwap(true, false) {
				return nil
			}
			relay.reached <- time.Now()
			select {
			case <-relay.release:
				return nil
			case <-response.Request.Context().Done():
				return response.Request.Context().Err()
			}
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "sandbox Worker link unavailable", http.StatusBadGateway)
		},
	}
	requests := make(chan struct{}, 8)
	relay.server = &http.Server{
		ReadHeaderTimeout: time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
		IdleTimeout: time.Second, MaxHeaderBytes: 8 << 10,
		BaseContext: func(net.Listener) context.Context { return c.run },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			select {
			case requests <- struct{}{}:
				defer func() { <-requests }()
			default:
				http.Error(w, "sandbox Worker link at capacity", http.StatusServiceUnavailable)
				return
			}
			if request.Method == http.MethodPost && request.URL.Path == peerCommandRPC && !relay.passCommand(w, request) {
				return
			}
			proxy.ServeHTTP(w, request)
		}),
	}
	c.ready = relay
	go func() {
		defer close(relay.done)
		_ = relay.server.Serve(listener)
	}()
	return nil
}

func (r *readyRelay) passCommand(w http.ResponseWriter, request *http.Request) bool {
	switch commandLinkMode(r.commandMode.Load()) {
	case linkDelayed:
		r.delayed.Add(1)
		delay := time.NewTimer(commandDelay)
		defer delay.Stop()
		select {
		case <-delay.C:
			return true
		case <-request.Context().Done():
			return false
		}
	case linkInterrupted:
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			http.Error(w, "sandbox could not interrupt its Worker link", http.StatusServiceUnavailable)
			return false
		}
		r.interrupted.Add(1)
		_ = conn.Close()
		return false
	default:
		return true
	}
}

func (r *readyRelay) close() error {
	err := r.server.Close()
	<-r.done
	return err
}
