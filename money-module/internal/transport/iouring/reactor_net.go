package iouring

import (
	"context"
	"net"
	"sync"
)

type netEventKind uint8

const (
	netEvAccept netEventKind = iota + 1
	netEvData
	netEvWriteDone
	netEvClose
)

type netEvent struct {
	kind netEventKind
	id   ConnID
	conn net.Conn
	data []byte
	err  error
}

type netConnState struct {
	raw     net.Conn
	writeCh chan []byte
	out     bool
	closing bool
}

// netReactor is a portable Go net.Listener implementation of Reactor.
// It serializes all Handler callbacks onto a single event-loop goroutine so
// upper protocol layers share the exact same single-threaded ownership model
// as the Linux io_uring reactor.
type netReactor struct {
	cfg     Config
	handler Handler
	ln      net.Listener

	events chan netEvent
	wakeCh chan struct{}
	stopCh chan struct{}

	conns    map[ConnID]*netConnState
	nextSlot uint32
	stopOnce sync.Once
}

func newNetReactor(cfg Config, h Handler) (*netReactor, error) {
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	return &netReactor{
		cfg:     cfg,
		handler: h,
		ln:      ln,
		events:  make(chan netEvent, 4096),
		wakeCh:  make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
		conns:   make(map[ConnID]*netConnState),
	}, nil
}

func (r *netReactor) TransportName() string { return "net-fallback" }
func (r *netReactor) Addr() net.Addr        { return r.ln.Addr() }

func (r *netReactor) Wake() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

func (r *netReactor) Write(id ConnID, data []byte) (int, bool) {
	if len(data) == 0 {
		return 0, true
	}
	cn, ok := r.conns[id]
	if !ok || cn.closing || cn.out {
		return 0, false
	}
	n := min(len(data), r.cfg.SendBufSize)
	chunk := make([]byte, n)
	copy(chunk, data[:n])
	cn.out = true
	// writeCh has capacity 1 and cn.out == false guarantees it is empty.
	cn.writeCh <- chunk
	return n, true
}

func (r *netReactor) Close(id ConnID) {
	cn, ok := r.conns[id]
	if !ok || cn.closing {
		return
	}
	cn.closing = true
	_ = cn.raw.Close()
}

func (r *netReactor) Serve(ctx context.Context) error {
	var wg sync.WaitGroup

	stop := func() {
		r.stopOnce.Do(func() {
			close(r.stopCh)
			_ = r.ln.Close()
		})
	}
	defer func() {
		stop()
		for id, cn := range r.conns {
			_ = cn.raw.Close()
			if !cn.closing {
				cn.closing = true
			}
			r.handler.OnClose(id)
		}
		clear(r.conns)
		wg.Wait()
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := r.ln.Accept()
			if err != nil {
				return
			}
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			select {
			case r.events <- netEvent{kind: netEvAccept, conn: c}:
			case <-r.stopCh:
				_ = c.Close()
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.wakeCh:
			r.handler.OnWake()
		case ev := <-r.events:
			r.handleEvent(ev, &wg)
		}
	}
}

func (r *netReactor) handleEvent(ev netEvent, wg *sync.WaitGroup) {
	switch ev.kind {
	case netEvAccept:
		r.nextSlot++
		id := ConnID{Ring: 0, Slot: r.nextSlot, Gen: 1}
		cn := &netConnState{
			raw:     ev.conn,
			writeCh: make(chan []byte, 1),
		}
		r.conns[id] = cn
		r.handler.OnAccept(id)

		wg.Add(2)
		go r.readLoop(id, ev.conn, wg)
		go r.writeLoop(id, ev.conn, cn.writeCh, wg)

	case netEvData:
		cn, ok := r.conns[ev.id]
		if !ok || cn.closing {
			return
		}
		r.handler.OnData(ev.id, ev.data)

	case netEvWriteDone:
		cn, ok := r.conns[ev.id]
		if !ok {
			return
		}
		cn.out = false
		if ev.err != nil {
			r.Close(ev.id)
			return
		}
		if !cn.closing {
			r.handler.OnWriteReady(ev.id)
		}

	case netEvClose:
		cn, ok := r.conns[ev.id]
		if !ok {
			return
		}
		cn.closing = true
		_ = cn.raw.Close()
		close(cn.writeCh)
		delete(r.conns, ev.id)
		r.handler.OnClose(ev.id)
	}
}

func (r *netReactor) readLoop(id ConnID, c net.Conn, wg *sync.WaitGroup) {
	defer wg.Done()
	buf := make([]byte, r.cfg.RecvBufSize)
	for {
		n, err := c.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			select {
			case r.events <- netEvent{kind: netEvData, id: id, data: chunk}:
			case <-r.stopCh:
				return
			}
		}
		if err != nil {
			select {
			case r.events <- netEvent{kind: netEvClose, id: id}:
			case <-r.stopCh:
			}
			return
		}
	}
}

func (r *netReactor) writeLoop(id ConnID, c net.Conn, writeCh <-chan []byte, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case chunk, ok := <-writeCh:
			if !ok {
				return
			}
			var writeErr error
			for len(chunk) > 0 {
				n, err := c.Write(chunk)
				if err != nil {
					writeErr = err
					break
				}
				chunk = chunk[n:]
			}
			select {
			case r.events <- netEvent{kind: netEvWriteDone, id: id, err: writeErr}:
			case <-r.stopCh:
				return
			}
		case <-r.stopCh:
			return
		}
	}
}
