package telemetry

import (
	"net"
	"sync/atomic"
)

type serviceSocketMetrics struct {
	enabled  atomic.Bool
	received atomic.Uint64
	sent     atomic.Uint64
}

// MonitorServiceListener meters bytes read and written on accepted sockets.
// Call during startup, before loading capabilities. The listener belongs to
// the runtime service, with TLS (when configured) applied above this layer.
func (t *Telemetry) MonitorServiceListener(listener net.Listener) net.Listener {
	t.serviceSockets.enabled.Store(true)
	return &meteredListener{Listener: listener, metrics: &t.serviceSockets}
}

func (t *Telemetry) ServiceSocketBytes() (received, sent uint64, enabled bool) {
	if t == nil || !t.serviceSockets.enabled.Load() {
		return 0, 0, false
	}
	return t.serviceSockets.received.Load(), t.serviceSockets.sent.Load(), true
}

type meteredListener struct {
	net.Listener
	metrics *serviceSocketMetrics
}

func (l *meteredListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &meteredConn{Conn: conn, metrics: l.metrics}, nil
}

type meteredConn struct {
	net.Conn
	metrics *serviceSocketMetrics
}

func (c *meteredConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.metrics.received.Add(uint64(n))
	}
	return n, err
}

func (c *meteredConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.metrics.sent.Add(uint64(n))
	}
	return n, err
}
