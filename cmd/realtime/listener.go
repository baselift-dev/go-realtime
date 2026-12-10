package main

import (
	"net"
	"sync"
)

type limitListener struct {
	net.Listener
	semaphore chan struct{}
}

func newLimitListener(listener net.Listener, limit int) net.Listener {
	return &limitListener{Listener: listener, semaphore: make(chan struct{}, limit)}
}

func (l *limitListener) Accept() (net.Conn, error) {
	l.semaphore <- struct{}{}
	conn, err := l.Listener.Accept()
	if err != nil {
		<-l.semaphore
		return nil, err
	}
	return &limitConn{Conn: conn, release: func() { <-l.semaphore }}, nil
}

type limitConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
