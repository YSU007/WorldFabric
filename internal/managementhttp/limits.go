package managementhttp

import (
	"net"
	"sync"
)

type limitedListener struct {
	net.Listener
	slots  chan struct{}
	closed chan struct{}
	once   sync.Once
}

func LimitConnections(listener net.Listener, maxOpen int) net.Listener {
	return &limitedListener{Listener: listener, slots: make(chan struct{}, maxOpen), closed: make(chan struct{})}
}

func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.closed:
		return nil, net.ErrClosed
	}
	release := func() { <-l.slots }
	connection, err := l.Listener.Accept()
	if err != nil {
		release()
		return nil, err
	}
	return &limitedConnection{Conn: connection, release: release}, nil
}

func (l *limitedListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

type limitedConnection struct {
	net.Conn
	release func()
	once    sync.Once
}

func (c *limitedConnection) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
