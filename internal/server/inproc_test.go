package server

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestServeConnReturnsWhenPeerCloses(t *testing.T) {
	s := New(Options{}, DispatchFunc(func(_ context.Context, _ *Conn, _ [][]byte) {}))
	serverConn, clientConn := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- s.ServeConn(serverConn) }()

	if err := clientConn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeConn: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ServeConn did not return after the peer closed")
	}
}
