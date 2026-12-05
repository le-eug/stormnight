//go:build linux

package iouring

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

type echoHandler struct {
	reactor Reactor
	pending map[ConnID][]byte
}

func (e *echoHandler) OnAccept(id ConnID) {
	e.pending[id] = nil
}

func (e *echoHandler) OnData(id ConnID, data []byte) {
	e.pending[id] = append(e.pending[id], data...)
	e.flush(id)
}

func (e *echoHandler) OnWriteReady(id ConnID) {
	e.flush(id)
}

func (e *echoHandler) OnClose(id ConnID) {
	delete(e.pending, id)
}

func (e *echoHandler) OnWake() {}

func (e *echoHandler) flush(id ConnID) {
	buf := e.pending[id]
	if len(buf) == 0 {
		return
	}
	n, ok := e.reactor.Write(id, buf)
	if ok && n > 0 {
		if n == len(buf) {
			e.pending[id] = buf[:0]
		} else {
			e.pending[id] = append(buf[:0], buf[n:]...)
		}
	}
}

func TestURingEchoLoopback(t *testing.T) {
	cfg := DefaultConfig("127.0.0.1:0")
	cfg.Mode = "auto"
	cfg.Listeners = 2
	cfg.RecvBufCount = 256
	cfg.SendBufCount = 64

	h := &echoHandler{pending: make(map[ConnID][]byte)}
	r, err := NewReactor(cfg, h)
	if err != nil {
		t.Fatalf("NewReactor: %v", err)
	}
	h.reactor = r
	t.Logf("active transport: %s on %s", r.TransportName(), r.Addr())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Serve(ctx)
	}()

	// Give the reactor a moment to enter wait() before connecting.
	time.Sleep(20 * time.Millisecond)

	conn, err := net.DialTimeout("tcp", r.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	payload := bytes.Repeat([]byte("stormnight-iouring-"), 5000) // ~95 KB (> 64 KB send slab)
	go func() {
		_, _ = conn.Write(payload)
	}()

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("readFull: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo payload mismatch")
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("reactor did not stop on context cancel")
	}
}
