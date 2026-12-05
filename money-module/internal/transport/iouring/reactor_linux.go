//go:build linux

package iouring

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	maxRings  = 16
	sqEntries = 4096
	cqEntries = 32768

	kindAccept = 1
	kindRecv   = 2
	kindSend   = 3
	kindClose  = 4
	kindWake   = 5
	kindIgnore = 6
)

func makeTag(kind, ri int, gen uint16, n uint32) uint64 {
	return uint64(kind)<<56 | uint64(ri)<<48 | uint64(gen)<<32 | uint64(n)
}

func unpackTag(t uint64) (kind, ri int, gen uint16, n uint32) {
	return int(t >> 56), int((t >> 48) & 0xff), uint16(t >> 32), uint32(t)
}

type connState struct {
	gen      uint16
	closing  bool
	sendWait bool
	out      int32 // send buffer index + 1, or 0 when idle
}

type ringState struct {
	u           *ring
	recv        *bufPool
	conns       []connState
	open        int
	full        bool
	armed       []bool
	starved     []ConnID
	starvedHead int
}

type uringReactor struct {
	cfg     Config
	handler Handler

	lfds      []int
	addr      *net.TCPAddr
	wakeMu    sync.RWMutex
	wakeFD    int
	wakeArmed bool

	slots     int
	margin    int
	rings     []*ringState
	accepting int

	// Off-heap send buffer slab (shared across all rings, reactor-thread owned).
	sendMem  []byte
	sendFree []int32
	sendLen  []int32
	sendOff  []int32
	sendRing []uint8
	sendSlot []uint32
	sendWait []ConnID

	wakePending atomic.Bool
	stopped     atomic.Bool
}

func newPlatformReactor(cfg Config, h Handler) (Reactor, error) {
	if cfg.Mode == "off" {
		return newNetReactor(cfg, h)
	}

	if err := probeURing(); err != nil {
		if cfg.Mode == "require" {
			return nil, fmt.Errorf("io_uring required but unavailable: %w", err)
		}
		if isURingUnsupported(err) {
			log.Printf("io_uring unavailable (%v); falling back to Go net transport", err)
			return newNetReactor(cfg, h)
		}
		return nil, err
	}

	return newURingReactor(cfg, h)
}

func isURingUnsupported(err error) bool {
	return errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.ENOMEM)
}

// probeURing verifies kernel + seccomp support for io_uring features before
// committing to the io_uring reactor. Runs on a locked OS thread because of
// SETUP_SINGLE_ISSUER.
func probeURing() error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	r, err := newRing(8, 16)
	if err != nil {
		return err
	}
	defer r.close()

	if err := r.registerFileTable(16); err != nil {
		return err
	}
	p, err := r.newBufPool(0, 16, 4096)
	if err != nil {
		return err
	}
	p.close()
	return nil
}

func newURingReactor(cfg Config, h Handler) (*uringReactor, error) {
	lfds, boundAddr, err := listenReusePort(cfg.Addr, cfg.Listeners)
	if err != nil {
		return nil, err
	}

	wakeFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		closeFDs(lfds)
		return nil, fmt.Errorf("eventfd: %w", err)
	}

	sendMem, err := mmapAnon(cfg.SendBufCount * cfg.SendBufSize)
	if err != nil {
		_ = unix.Close(wakeFD)
		closeFDs(lfds)
		return nil, err
	}

	sendFree := make([]int32, 0, cfg.SendBufCount)
	for i := cfg.SendBufCount - 1; i >= 0; i-- {
		sendFree = append(sendFree, int32(i))
	}

	slots := raiseFileLimit()
	margin := min(max(slots/8, 64), 1024, slots/4)

	return &uringReactor{
		cfg:      cfg,
		handler:  h,
		lfds:     lfds,
		addr:     boundAddr,
		wakeFD:   wakeFD,
		slots:    slots,
		margin:   margin,
		sendMem:  sendMem,
		sendFree: sendFree,
		sendLen:  make([]int32, cfg.SendBufCount),
		sendOff:  make([]int32, cfg.SendBufCount),
		sendRing: make([]uint8, cfg.SendBufCount),
		sendSlot: make([]uint32, cfg.SendBufCount),
	}, nil
}

func (r *uringReactor) TransportName() string { return "io_uring" }
func (r *uringReactor) Addr() net.Addr        { return r.addr }

func (r *uringReactor) Wake() {
	if r.wakePending.CompareAndSwap(false, true) {
		r.wakeMu.RLock()
		if r.wakeFD >= 0 {
			var one [8]byte
			one[0] = 1
			_, _ = unix.Write(r.wakeFD, one[:])
		}
		r.wakeMu.RUnlock()
	}
}

func (r *uringReactor) Write(id ConnID, data []byte) (int, bool) {
	if len(data) == 0 {
		return 0, true
	}
	if int(id.Ring) >= len(r.rings) {
		return 0, false
	}
	rs := r.rings[id.Ring]
	if int(id.Slot) >= len(rs.conns) {
		return 0, false
	}
	cn := &rs.conns[id.Slot]
	if cn.gen != id.Gen || cn.closing || cn.out != 0 {
		return 0, false
	}
	if len(r.sendFree) == 0 {
		if !cn.sendWait {
			cn.sendWait = true
			r.sendWait = append(r.sendWait, id)
		}
		return 0, false
	}

	buf := int(r.sendFree[len(r.sendFree)-1])
	r.sendFree = r.sendFree[:len(r.sendFree)-1]

	n := min(len(data), r.cfg.SendBufSize)
	copy(r.sendMem[buf*r.cfg.SendBufSize:], data[:n])
	r.sendLen[buf] = int32(n)
	r.sendOff[buf] = 0
	r.sendRing[buf] = id.Ring
	r.sendSlot[buf] = id.Slot
	cn.out = int32(buf) + 1

	r.queueSend(int(id.Ring), id.Slot, buf)
	return n, true
}

func (r *uringReactor) Close(id ConnID) {
	if int(id.Ring) >= len(r.rings) {
		return
	}
	rs := r.rings[id.Ring]
	if int(id.Slot) >= len(rs.conns) {
		return
	}
	r.closeConn(int(id.Ring), id.Slot, id.Gen)
}

func (r *uringReactor) Serve(ctx context.Context) error {
	// Pin this goroutine to one OS thread before creating rings (required by
	// IORING_SETUP_SINGLE_ISSUER + IORING_SETUP_DEFER_TASKRUN).
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer r.cleanup()

	if err := r.addRing(); err != nil {
		return err
	}
	r.armAccepts(0)
	r.armWake()

	// Wake the blocking io_uring_enter immediately on context cancellation.
	stopDone := make(chan struct{})
	defer close(stopDone)
	go func() {
		select {
		case <-ctx.Done():
			r.stopped.Store(true)
			r.Wake()
		case <-stopDone:
		}
	}()

	for !r.stopped.Load() {
		// Fast path: if completions are already sitting in ring 0's CQ, submit
		// any pending SQEs non-blockingly (RawSyscall6) without paying a Go
		// scheduler P-handoff in blocking wait().
		if r.rings[0].u.cqReady() > 0 {
			r.rings[0].u.submit()
		} else {
			if err := r.rings[0].u.wait(r.cfg.MinComplete, r.cfg.WaitWindow); err != nil {
				if r.stopped.Load() {
					break
				}
				return err
			}
		}
		for _, rs := range r.rings[1:] {
			rs.u.poll()
		}

		for ri, rs := range r.rings {
			rs.u.drain(func(c *cqe) { r.complete(ri, rs, c) })
		}

		if r.stopped.Load() {
			break
		}

		// Drain any worker completions that arrived during this pass right away
		// so they flush in the same iteration instead of waiting on another eventfd RTT.
		r.handler.OnWake()

		for _, rs := range r.rings[1:] {
			rs.u.submit()
		}
		for ri, rs := range r.rings {
			r.rearmStarved(ri, rs)
		}
	}

	return nil
}

func (r *uringReactor) cleanup() {
	for ri, rs := range r.rings {
		for slot := range rs.conns {
			cn := &rs.conns[slot]
			if cn.gen != 0 && !cn.closing && rs.open > 0 {
				r.handler.OnClose(ConnID{Ring: uint8(ri), Slot: uint32(slot), Gen: cn.gen})
				cn.closing = true
				rs.open--
			}
		}
		if rs.recv != nil {
			rs.recv.close()
		}
		if rs.u != nil {
			rs.u.close()
		}
	}
	r.rings = nil
	closeFDs(r.lfds)
	r.lfds = nil
	r.wakeMu.Lock()
	if r.wakeFD >= 0 {
		_ = unix.Close(r.wakeFD)
		r.wakeFD = -1
	}
	r.wakeMu.Unlock()
	if r.sendMem != nil {
		_ = syscall.Munmap(r.sendMem)
		r.sendMem = nil
	}
}

func (r *uringReactor) addRing() error {
	u, err := newRing(sqEntries, cqEntries)
	if err != nil {
		return err
	}
	if err := u.registerFileTable(uint32(r.slots)); err != nil {
		u.close()
		return err
	}
	pool, err := u.newBufPool(0, r.cfg.RecvBufCount, r.cfg.RecvBufSize)
	if err != nil {
		u.close()
		return err
	}
	r.rings = append(r.rings, &ringState{
		u:     u,
		recv:  pool,
		conns: make([]connState, r.slots),
		armed: make([]bool, len(r.lfds)),
	})
	return nil
}

func (r *uringReactor) armWake() {
	if r.wakeArmed {
		return
	}
	e := r.rings[0].u.next()
	e.opcode = opPollAdd
	e.fd = int32(r.wakeFD)
	e.opFlags = unix.POLLIN
	e.userData = makeTag(kindWake, 0, 0, 0)
	r.wakeArmed = true
}

func (r *uringReactor) armAccepts(ri int) {
	r.accepting = ri
	rs := r.rings[ri]
	for li := range r.lfds {
		if !rs.armed[li] {
			r.armAccept(ri, li)
		}
	}
}

func (r *uringReactor) armAccept(ri, li int) {
	rs := r.rings[ri]
	e := rs.u.next()
	e.opcode = opAccept
	e.fd = int32(r.lfds[li])
	e.ioprio = acceptMultishot
	e.fileIndex = fileIndexAlloc
	e.userData = makeTag(kindAccept, ri, 0, uint32(li))
	rs.armed[li] = true
}

func (r *uringReactor) armRecv(ri int, slot uint32) {
	rs := r.rings[ri]
	e := rs.u.next()
	e.opcode = opRecv
	e.fd = int32(slot)
	e.ioprio = recvMultishot
	e.flags = sqeFixedFile | sqeBufferSelect
	e.bufGroup = rs.recv.group
	e.userData = makeTag(kindRecv, ri, rs.conns[slot].gen, slot)
}

func (r *uringReactor) queueSend(ri int, slot uint32, buf int) {
	rs := r.rings[ri]
	off := buf*r.cfg.SendBufSize + int(r.sendOff[buf])
	e := rs.u.next()
	e.opcode = opSend
	e.fd = int32(slot)
	e.flags = sqeFixedFile
	e.addr = uint64(uintptr(unsafe.Pointer(&r.sendMem[off])))
	e.len = uint32(r.sendLen[buf] - r.sendOff[buf])
	e.opFlags = syscall.MSG_NOSIGNAL
	e.userData = makeTag(kindSend, ri, rs.conns[slot].gen, uint32(buf))
}

func (r *uringReactor) closeConn(ri int, slot uint32, expectedGen uint16) {
	rs := r.rings[ri]
	cn := &rs.conns[slot]
	if cn.gen != expectedGen || cn.closing {
		return
	}
	cn.closing = true
	rs.u.reserve(2)

	e := rs.u.next()
	e.opcode = opShutdown
	e.fd = int32(slot)
	e.flags = sqeFixedFile | sqeIOHardlink
	e.len = syscall.SHUT_RDWR
	e.userData = makeTag(kindIgnore, ri, 0, 0)

	e = rs.u.next()
	e.opcode = opClose
	e.fileIndex = int32(slot) + 1
	e.userData = makeTag(kindClose, ri, cn.gen, slot)
}

func (r *uringReactor) complete(ri int, rs *ringState, c *cqe) {
	kind, _, gen, n := unpackTag(c.userData)
	switch kind {
	case kindAccept:
		li := int(n)
		switch {
		case c.res >= 0:
			slot := uint32(c.res)
			cn := &rs.conns[slot]
			nextGen := cn.gen + 1
			if nextGen == 0 {
				nextGen = 1
			}
			*cn = connState{gen: nextGen}
			rs.open++
			r.armRecv(ri, slot)
			r.handler.OnAccept(ConnID{Ring: uint8(ri), Slot: slot, Gen: nextGen})
			if rs.open+r.margin >= r.slots {
				r.ringFull(ri)
			}
		case c.res == -int32(syscall.ENFILE), c.res == -int32(syscall.ENOSPC):
			r.ringFull(ri)
		}
		if c.flags&cqeFMore == 0 {
			rs.armed[li] = false
			if ri == r.accepting && !rs.full && !r.stopped.Load() {
				r.armAccept(ri, li)
			}
		}

	case kindRecv:
		slot := n
		cn := &rs.conns[slot]
		hasBuf := c.flags&cqeFBuffer != 0
		bufID := uint16(c.flags >> 16)
		if cn.gen != gen || cn.closing {
			if hasBuf {
				rs.recv.give(bufID)
			}
			return
		}
		if c.res <= 0 {
			if c.res == -int32(syscall.ENOBUFS) {
				rs.starved = append(rs.starved, ConnID{Ring: uint8(ri), Slot: slot, Gen: cn.gen})
				return
			}
			r.closeConn(ri, slot, cn.gen)
			return
		}
		r.handler.OnData(ConnID{Ring: uint8(ri), Slot: slot, Gen: cn.gen}, rs.recv.data(bufID, int(c.res)))
		rs.recv.give(bufID)
		if c.flags&cqeFMore == 0 && !cn.closing {
			r.armRecv(ri, slot)
		}

	case kindSend:
		buf := int(n)
		slot := r.sendSlot[buf]
		cn := &rs.conns[slot]
		live := cn.gen == gen && !cn.closing && cn.out == int32(buf)+1
		if live && c.res > 0 && r.sendOff[buf]+c.res < r.sendLen[buf] {
			r.sendOff[buf] += c.res
			r.queueSend(ri, slot, buf)
			return
		}
		r.sendFree = append(r.sendFree, int32(buf))
		if live {
			cn.out = 0
			id := ConnID{Ring: uint8(ri), Slot: slot, Gen: cn.gen}
			if c.res < 0 {
				r.closeConn(ri, slot, cn.gen)
			} else {
				r.handler.OnWriteReady(id)
			}
		}
		r.notifySendWaiters()

	case kindClose:
		slot := n
		cn := &rs.conns[slot]
		if cn.gen != gen {
			return
		}
		id := ConnID{Ring: uint8(ri), Slot: slot, Gen: gen}
		r.handler.OnClose(id)
		cn.closing = false
		cn.sendWait = false
		cn.out = 0
		cn.gen++
		if cn.gen == 0 {
			cn.gen = 1
		}
		rs.open--
		if rs.full && rs.open+2*r.margin < r.slots {
			rs.full = false
			if r.rings[r.accepting].full {
				r.armAccepts(ri)
			}
		}

	case kindWake:
		r.wakeArmed = false
		var tmp [8]byte
		_, _ = unix.Read(r.wakeFD, tmp[:])
		r.wakePending.Store(false)
		if !r.stopped.Load() {
			r.armWake()
			r.handler.OnWake()
		}
	}
}

func (r *uringReactor) notifySendWaiters() {
	if len(r.sendWait) == 0 || len(r.sendFree) == 0 {
		return
	}
	waiters := r.sendWait
	r.sendWait = nil
	for i, id := range waiters {
		if len(r.sendFree) == 0 {
			r.sendWait = append(r.sendWait, waiters[i:]...)
			return
		}
		if int(id.Ring) < len(r.rings) && int(id.Slot) < len(r.rings[id.Ring].conns) {
			cn := &r.rings[id.Ring].conns[id.Slot]
			if cn.gen == id.Gen && !cn.closing && cn.sendWait {
				cn.sendWait = false
				if cn.out == 0 {
					r.handler.OnWriteReady(id)
				}
			}
		}
	}
}

func (r *uringReactor) ringFull(ri int) {
	rs := r.rings[ri]
	if rs.full {
		return
	}
	rs.full = true
	for li := range rs.armed {
		if rs.armed[li] {
			e := rs.u.next()
			e.opcode = opAsyncCancel
			e.fd = -1
			e.addr = makeTag(kindAccept, ri, 0, uint32(li))
			e.userData = makeTag(kindIgnore, ri, 0, 0)
		}
	}
	for i, other := range r.rings {
		if !other.full {
			r.armAccepts(i)
			return
		}
	}
	if len(r.rings) == maxRings {
		log.Printf("io_uring: all %d rings are full", maxRings)
		return
	}
	if err := r.addRing(); err != nil {
		log.Printf("io_uring: cannot add spillover ring: %v", err)
		return
	}
	r.armAccepts(len(r.rings) - 1)
}

func (r *uringReactor) rearmStarved(ri int, rs *ringState) {
	for n := 0; rs.starvedHead < len(rs.starved) && n < r.cfg.RecvBufCount; rs.starvedHead++ {
		id := rs.starved[rs.starvedHead]
		cn := &rs.conns[id.Slot]
		if cn.gen == id.Gen && !cn.closing {
			r.armRecv(ri, id.Slot)
			n++
		}
	}
	if rs.starvedHead == len(rs.starved) {
		rs.starved = rs.starved[:0]
		rs.starvedHead = 0
	}
}

func listenReusePort(addr string, count int) ([]int, *net.TCPAddr, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, nil, fmt.Errorf("parse listen address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, nil, fmt.Errorf("invalid listen port %q", portStr)
	}

	var ip4 [4]byte
	if host != "" && host != "0.0.0.0" && host != "::" {
		ip := net.ParseIP(host).To4()
		if ip == nil {
			return nil, nil, fmt.Errorf("unsupported non-IPv4 listen host %q", host)
		}
		copy(ip4[:], ip)
	}

	fds := make([]int, 0, count)
	boundPort := port
	for i := 0; i < count; i++ {
		fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			closeFDs(fds)
			return nil, nil, fmt.Errorf("socket: %w", err)
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			_ = unix.Close(fd)
			closeFDs(fds)
			return nil, nil, fmt.Errorf("SO_REUSEADDR: %w", err)
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEPORT, 1); err != nil {
			_ = unix.Close(fd)
			closeFDs(fds)
			return nil, nil, fmt.Errorf("SO_REUSEPORT: %w", err)
		}
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1); err != nil {
			_ = unix.Close(fd)
			closeFDs(fds)
			return nil, nil, fmt.Errorf("TCP_NODELAY: %w", err)
		}
		sa := &unix.SockaddrInet4{Port: boundPort, Addr: ip4}
		if err := unix.Bind(fd, sa); err != nil {
			_ = unix.Close(fd)
			closeFDs(fds)
			return nil, nil, fmt.Errorf("bind %s: %w", addr, err)
		}
		if i == 0 && boundPort == 0 {
			actual, err := unix.Getsockname(fd)
			if err != nil {
				_ = unix.Close(fd)
				closeFDs(fds)
				return nil, nil, fmt.Errorf("getsockname: %w", err)
			}
			boundPort = actual.(*unix.SockaddrInet4).Port
		}
		if err := unix.Listen(fd, 65535); err != nil {
			_ = unix.Close(fd)
			closeFDs(fds)
			return nil, nil, fmt.Errorf("listen: %w", err)
		}
		fds = append(fds, fd)
	}

	boundAddr := &net.TCPAddr{
		IP:   net.IPv4(ip4[0], ip4[1], ip4[2], ip4[3]),
		Port: boundPort,
	}
	return fds, boundAddr, nil
}

func raiseFileLimit() int {
	var l syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &l); err != nil {
		return 65535
	}
	if l.Cur < l.Max {
		l.Cur = l.Max
		_ = syscall.Setrlimit(syscall.RLIMIT_NOFILE, &l)
	}
	return int(min(l.Cur, 65535))
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}
}
