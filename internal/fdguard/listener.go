package fdguard

import (
	"context"
	"net"
	"sync"
)

type GovernedListener struct {
	net.Listener
	governor *Governor
	ctx      context.Context
	cancel   context.CancelFunc
	once     sync.Once
}

func NewGovernedListener(inner net.Listener, governor *Governor) *GovernedListener {
	ctx, cancel := context.WithCancel(context.Background())
	return &GovernedListener{
		Listener: inner,
		governor: governor,
		ctx:      ctx,
		cancel:   cancel,
	}
}

func (l *GovernedListener) Accept() (net.Conn, error) {
	for {
		if err := l.governor.AcquireConnection(l.ctx); err != nil {
			return nil, err
		}
		conn, err := l.Listener.Accept()
		if err != nil {
			l.governor.ReleaseConnection()
			return nil, err
		}
		return &trackedConn{
			Conn:    conn,
			release: l.governor.ReleaseConnection,
		}, nil
	}
}

func (l *GovernedListener) Close() error {
	l.once.Do(l.cancel)
	return l.Listener.Close()
}

type trackedConn struct {
	net.Conn
	release func()
	once    sync.Once
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

func (c *trackedConn) CloseWrite() error {
	if closer, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return closer.CloseWrite()
	}
	return nil
}
