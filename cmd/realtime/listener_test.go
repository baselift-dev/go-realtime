package main

import (
	"net"
	"testing"
	"time"
)

func TestLimitListenerReleasesCapacityOnClose(t *testing.T) {
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	limited := newLimitListener(base, 1)
	accepted := make(chan net.Conn, 2)
	errors := make(chan error, 1)
	go func() {
		for i := 0; i < 2; i++ {
			conn, acceptErr := limited.Accept()
			if acceptErr != nil {
				errors <- acceptErr
				return
			}
			accepted <- conn
		}
	}()

	firstClient, err := net.Dial("tcp", base.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer firstClient.Close()
	firstServer := awaitAccepted(t, accepted, errors)
	secondClient, err := net.Dial("tcp", base.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer secondClient.Close()
	select {
	case conn := <-accepted:
		conn.Close()
		t.Fatal("second connection was exposed before capacity was released")
	case err := <-errors:
		t.Fatal(err)
	case <-time.After(100 * time.Millisecond):
	}
	if err = firstServer.Close(); err != nil {
		t.Fatal(err)
	}
	secondServer := awaitAccepted(t, accepted, errors)
	_ = secondServer.Close()
}

func awaitAccepted(t *testing.T, accepted <-chan net.Conn, errors <-chan error) net.Conn {
	t.Helper()
	select {
	case conn := <-accepted:
		return conn
	case err := <-errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for accepted connection")
	}
	return nil
}
