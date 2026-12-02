package meshnode

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

const (
	standbyProbeInterval = 200 * time.Millisecond
	standbyProbeTimeout  = 150 * time.Millisecond
	standbyProbeMaxGap   = 2*standbyProbeInterval + standbyProbeTimeout
	standbyProbeFailures = 3
)

// standbyProbe belongs to the serial standby loop. The pending plan is kept
// separately so a lost reserve or publish acknowledgement can be reconciled.
type standbyProbe struct {
	client       *http.Client
	reservation  *standbyProbeReservation
	revision     int64
	source       authority.LeasedMemberObservation
	firstFailure time.Time
	lastFailure  time.Time
	failures     int
}

type standbyProbeReservation struct {
	plan     mesh.TopologyPlan
	source   authority.LeasedMemberObservation
	revision int64
	reported bool
}

func newStandbyProbe(client *http.Client) *standbyProbe {
	transport := http.DefaultTransport
	if client != nil && client.Transport != nil {
		transport = telemetry.BaseHTTPTransport(client.Transport)
	}
	peer, ok := transport.(*http.Transport)
	if !ok {
		return &standbyProbe{} // An opaque transport cannot ensure a direct anonymous probe.
	}
	tlsConfig := peer.TLSClientConfig.Clone()
	if tlsConfig != nil {
		tlsConfig.Certificates = nil
		tlsConfig.GetClientCertificate = nil
		tlsConfig.ClientSessionCache = nil
	}
	network := &http.Transport{
		DialContext:         (&net.Dialer{}).DialContext,
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        1,
		MaxIdleConnsPerHost: 1,
		MaxConnsPerHost:     1,
		IdleConnTimeout:     2 * standbyProbeInterval,
	}
	return &standbyProbe{client: &http.Client{
		Transport:     network,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (p *standbyProbe) resetFailures() {
	p.revision = 0
	p.source = authority.LeasedMemberObservation{}
	p.firstFailure = time.Time{}
	p.lastFailure = time.Time{}
	p.failures = 0
}

func (p *standbyProbe) recordFailure(revision int64, source authority.LeasedMemberObservation, now time.Time, grace time.Duration) bool {
	if p.failures == 0 || revision != p.revision || source != p.source || now.Sub(p.lastFailure) > standbyProbeMaxGap {
		p.resetFailures()
		p.revision, p.source, p.firstFailure = revision, source, now
	}
	p.lastFailure = now
	if p.failures < standbyProbeFailures {
		p.failures++
	}
	return p.failures == standbyProbeFailures && now.Sub(p.firstFailure) >= grace
}

func (p *standbyProbe) sourceUnreachable(ctx context.Context, endpoint string) bool {
	if p.client == nil || !mesh.ValidEndpoint(endpoint) || ctx.Err() != nil {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, standbyProbeTimeout)
	defer cancel()
	// An expired deadline spent waiting in the local connection pool is
	// insufficient. A countable timeout must have attempted network I/O.
	var networkStarted atomic.Bool
	probeCtx = httptrace.WithClientTrace(probeCtx, &httptrace.ClientTrace{
		ConnectStart: func(string, string) { networkStarted.Store(true) },
		GotConn:      func(httptrace.GotConnInfo) { networkStarted.Store(true) },
	})
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, strings.TrimSuffix(endpoint, "/")+"/healthz", nil)
	if err != nil {
		return false
	}
	response, err := p.client.Do(req)
	if response != nil {
		if response.ContentLength >= 0 && response.ContentLength <= 256 {
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 256))
		}
		_ = response.Body.Close()
		return false // Any HTTP response proves reachability.
	}
	timedOut := networkStarted.Load() && errors.Is(probeCtx.Err(), context.DeadlineExceeded)
	return ctx.Err() == nil && isStandbyTransportFailure(err, timedOut)
}

func isStandbyTransportFailure(err error, timedOut bool) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var dns *net.DNSError
	var op *net.OpError
	if errors.As(err, &dns) || (errors.As(err, &op) && op.Op == "proxyconnect") {
		return false
	}
	if runtime.GOOS == "windows" {
		// Native Winsock errors differ from syscall's POSIX emulation values.
		var errno syscall.Errno
		if errors.As(err, &errno) {
			switch errno {
			case 10051, 10054, 10060, 10061, 10065: // unreachable, reset, timeout, refused, host unreachable
				return true
			}
		}
	}
	return (timedOut && errors.Is(err, context.DeadlineExceeded)) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ETIMEDOUT) || errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (n *Node) isProbePrimary(node foundation.NodeID, cell foundation.CellID) bool {
	for _, assignment := range n.config.Assignments {
		if assignment.Cell == cell {
			return assignment.Node == node
		}
	}
	return false
}

func (n *Node) confirmsEarlyMembership() bool {
	if n.config.StandbyFailureProbeGrace == 0 || !n.isProbePrimary(n.member.Node, n.member.Cell) {
		return false
	}
	for _, standby := range n.config.Standby {
		if standby.Cell == n.member.Cell {
			return true
		}
	}
	return false
}
