//go:build linux

// Minimal raw Linux io_uring syscall binding modeled on go-iouring-DblD.
// All ring structures and kernel-shared buffers live in mmap'd memory outside
// the Go heap so the GC never scans or relocates them.
package iouring

import (
	"fmt"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// Constants from include/uapi/linux/io_uring.h (Linux 6.1+ / Ubuntu 24.04 6.8).
// Syscall numbers 425/426/427 are architecture-independent on modern Linux (amd64 & arm64).
const (
	sysIoUringSetup    = 425
	sysIoUringEnter    = 426
	sysIoUringRegister = 427

	setupCQSize       = 1 << 3  // caller chooses CQ size
	setupSubmitAll    = 1 << 7  // continue submitting even if an SQE fails inline
	setupSingleIssuer = 1 << 12 // single OS thread submits; kernel skips submission lock
	setupDeferTaskrun = 1 << 13 // run task work during io_uring_enter instead of interrupting

	enterGetEvents = 1 << 0
	enterExtArg    = 1 << 3

	opPollAdd     = 6
	opAccept      = 13
	opAsyncCancel = 14
	opClose       = 19
	opSend        = 26
	opRecv        = 27
	opShutdown    = 34

	acceptMultishot = 1 << 0
	recvMultishot   = 1 << 1

	sqeFixedFile    = 1 << 0
	sqeIOHardlink   = 1 << 3
	sqeBufferSelect = 1 << 5

	registerFiles2   = 13
	rsrcSparse       = 1 << 0
	fileIndexAlloc   = -1
	registerPbufRing = 22

	cqeFBuffer = 1 << 0
	cqeFMore   = 1 << 1

	offSQRing = 0
	offSQEs   = 0x10000000
)

// sqe is one 64-byte io_uring submission queue entry.
type sqe struct {
	opcode      uint8
	flags       uint8
	ioprio      uint16
	fd          int32
	off         uint64
	addr        uint64
	len         uint32
	opFlags     uint32
	userData    uint64
	bufGroup    uint16
	personality uint16
	fileIndex   int32
	addr3       uint64
	_           uint64
}

// cqe is one 16-byte io_uring completion queue entry.
type cqe struct {
	userData uint64
	res      int32
	flags    uint32
}

type ringOffsets struct {
	head, tail, ringMask, ringEntries, flagsOrOverflow, droppedOrCqes, arrayOrFlags, resv1 uint32
	userAddr                                                                               uint64
}

type uringParams struct {
	sqEntries, cqEntries, flags, sqThreadCPU, sqThreadIdle, features, wqFd uint32
	resv                                                                   [3]uint32
	sqOff, cqOff                                                           ringOffsets
}

type timespec struct {
	sec, nsec int64
}

type getEventsArg struct {
	sigmask   uint64
	sigmaskSz uint32
	_         uint32
	ts        uint64
}

type ring struct {
	fd      int
	ringMem []byte
	sqeMem  []byte

	arg getEventsArg
	ts  timespec

	sqHead, sqTail *uint32
	sqMask         uint32
	sqEntries      uint32
	sqes           []sqe
	tail           uint32
	submitted      uint32

	cqHead, cqTail *uint32
	cqMask         uint32
	cqes           []cqe
}

func mmapAnon(size int) ([]byte, error) {
	b, err := syscall.Mmap(
		-1,
		0,
		size,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON|syscall.MAP_NORESERVE,
	)
	if err != nil {
		return nil, fmt.Errorf("mmap %d bytes: %w", size, err)
	}
	return b, nil
}

func newRing(sqEntries, cqEntries uint32) (*ring, error) {
	if unsafe.Sizeof(sqe{}) != 64 || unsafe.Sizeof(cqe{}) != 16 || unsafe.Sizeof(uringParams{}) != 120 {
		return nil, fmt.Errorf("io_uring struct layout mismatch")
	}

	p := uringParams{
		cqEntries: cqEntries,
		flags:     setupCQSize | setupSubmitAll | setupSingleIssuer | setupDeferTaskrun,
	}
	fd, _, errno := syscall.Syscall(sysIoUringSetup, uintptr(sqEntries), uintptr(unsafe.Pointer(&p)), 0)
	if errno != 0 {
		return nil, fmt.Errorf("io_uring_setup: %w", errno)
	}

	r := &ring{fd: int(fd), sqEntries: p.sqEntries}

	sqSize := int(p.sqOff.arrayOrFlags) + int(p.sqEntries)*4
	cqSize := int(p.cqOff.droppedOrCqes) + int(p.cqEntries)*16
	size := max(sqSize, cqSize)

	ringMem, err := syscall.Mmap(
		r.fd,
		offSQRing,
		size,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_SHARED|syscall.MAP_POPULATE,
	)
	if err != nil {
		_ = syscall.Close(r.fd)
		return nil, fmt.Errorf("mmap rings: %w", err)
	}
	r.ringMem = ringMem

	base := unsafe.Pointer(&ringMem[0])
	u32 := func(off uint32) *uint32 { return (*uint32)(unsafe.Add(base, off)) }

	r.sqHead, r.sqTail, r.sqMask = u32(p.sqOff.head), u32(p.sqOff.tail), *u32(p.sqOff.ringMask)
	r.cqHead, r.cqTail, r.cqMask = u32(p.cqOff.head), u32(p.cqOff.tail), *u32(p.cqOff.ringMask)
	r.cqes = unsafe.Slice((*cqe)(unsafe.Add(base, p.cqOff.droppedOrCqes)), p.cqEntries)

	sqArray := unsafe.Slice(u32(p.sqOff.arrayOrFlags), p.sqEntries)
	for i := range sqArray {
		sqArray[i] = uint32(i)
	}

	sqeMem, err := syscall.Mmap(
		r.fd,
		offSQEs,
		int(p.sqEntries)*64,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_SHARED|syscall.MAP_POPULATE,
	)
	if err != nil {
		_ = syscall.Munmap(r.ringMem)
		_ = syscall.Close(r.fd)
		return nil, fmt.Errorf("mmap sqes: %w", err)
	}
	r.sqeMem = sqeMem
	r.sqes = unsafe.Slice((*sqe)(unsafe.Pointer(&sqeMem[0])), p.sqEntries)
	return r, nil
}

func (r *ring) close() {
	if r == nil {
		return
	}
	if r.sqeMem != nil {
		_ = syscall.Munmap(r.sqeMem)
		r.sqeMem = nil
	}
	if r.ringMem != nil {
		_ = syscall.Munmap(r.ringMem)
		r.ringMem = nil
	}
	if r.fd >= 0 {
		_ = syscall.Close(r.fd)
		r.fd = -1
	}
}

// next returns a zeroed SQE slot, submitting pending SQEs if the SQ is full.
func (r *ring) next() *sqe {
	for i := 0; r.tail-atomic.LoadUint32(r.sqHead) == r.sqEntries; i++ {
		if i == 100 {
			panic("io_uring submission queue remained full")
		}
		// Submit without GETEVENTS first so a full CQ cannot block SQ draining.
		if r.pending() > 0 {
			r.submit()
		} else {
			r.poll()
		}
	}
	e := &r.sqes[r.tail&r.sqMask]
	*e = sqe{}
	r.tail++
	return e
}

func (r *ring) cqReady() uint32 {
	return atomic.LoadUint32(r.cqTail) - *r.cqHead
}

// reserve guarantees n contiguous SQEs fit without flushing in between (for linked pairs).
func (r *ring) reserve(n uint32) {
	if r.sqEntries-(r.tail-atomic.LoadUint32(r.sqHead)) < n {
		r.poll()
	}
}

func (r *ring) pending() uint32 {
	return r.tail - r.submitted
}

// enter executes io_uring_enter. Blocking waits use syscall.Syscall6 so the Go
// scheduler releases the P to worker goroutines; non-blocking polls/submits use
// syscall.RawSyscall6 to avoid scheduler transition overhead.
func (r *ring) enter(minComplete uint32, flags uintptr, timeout time.Duration, hasTimeout bool, blocking bool) error {
	atomic.StoreUint32(r.sqTail, r.tail)
	toSubmit := r.tail - r.submitted

	var arg, argSize uintptr
	if hasTimeout {
		r.ts = timespec{
			sec:  int64(timeout / time.Second),
			nsec: int64(timeout % time.Second),
		}
		r.arg = getEventsArg{ts: uint64(uintptr(unsafe.Pointer(&r.ts)))}
		arg = uintptr(unsafe.Pointer(&r.arg))
		argSize = unsafe.Sizeof(r.arg)
		flags |= enterExtArg
	}

	for {
		var n uintptr
		var errno syscall.Errno
		if blocking {
			n, _, errno = syscall.Syscall6(
				sysIoUringEnter,
				uintptr(r.fd),
				uintptr(toSubmit),
				uintptr(minComplete),
				flags,
				arg,
				argSize,
			)
		} else {
			n, _, errno = syscall.RawSyscall6(
				sysIoUringEnter,
				uintptr(r.fd),
				uintptr(toSubmit),
				uintptr(minComplete),
				flags,
				arg,
				argSize,
			)
		}

		switch errno {
		case 0:
			r.submitted += uint32(n)
			return nil
		case syscall.EINTR:
			continue
		case syscall.ETIME:
			r.submitted += toSubmit
			return nil
		case syscall.EBUSY, syscall.EAGAIN:
			return nil
		default:
			return fmt.Errorf("io_uring_enter: %w", errno)
		}
	}
}

// wait blocks until minComplete completions are ready (or window elapses if window > 0).
func (r *ring) wait(minComplete uint32, window time.Duration) error {
	if minComplete == 0 {
		minComplete = 1
	}
	return r.enter(minComplete, enterGetEvents, window, window > 0, true)
}

// poll harvests all immediately ready completions without blocking.
// Uses a zero timeout with minComplete=len(cqes) so Linux 6.8 DEFER_TASKRUN
// drains the full batch rather than capping at ~20 completions.
func (r *ring) poll() {
	_ = r.enter(uint32(len(r.cqes)), enterGetEvents, 0, true, false)
}

// submit pushes queued SQEs to the kernel without waiting for completions.
func (r *ring) submit() {
	if r.pending() > 0 {
		_ = r.enter(0, 0, 0, false, false)
	}
}

func (r *ring) registerFileTable(n uint32) error {
	reg := struct {
		nr, flags         uint32
		resv2, data, tags uint64
	}{nr: n, flags: rsrcSparse}
	if _, _, errno := syscall.Syscall6(
		sysIoUringRegister,
		uintptr(r.fd),
		registerFiles2,
		uintptr(unsafe.Pointer(&reg)),
		unsafe.Sizeof(reg),
		0,
		0,
	); errno != 0 {
		return fmt.Errorf("register file table (%d slots): %w", n, errno)
	}
	return nil
}

func (r *ring) drain(fn func(c *cqe)) int {
	head := *r.cqHead
	tail := atomic.LoadUint32(r.cqTail)
	n := int(tail - head)
	for ; head != tail; head++ {
		fn(&r.cqes[head&r.cqMask])
	}
	atomic.StoreUint32(r.cqHead, head)
	return n
}

// bufPool manages a kernel-provided buffer ring (IORING_REGISTER_PBUF_RING).
type bufPool struct {
	mem   []byte
	ring  []byte
	size  int
	mask  uint16
	tail  uint16
	group uint16
}

type bufReg struct {
	ringAddr    uint64
	ringEntries uint32
	bgid        uint16
	flags       uint16
	resv        [3]uint64
}

func (r *ring) newBufPool(group uint16, count, size int) (*bufPool, error) {
	if count <= 0 || count&(count-1) != 0 {
		return nil, fmt.Errorf("buffer count %d must be a positive power of two", count)
	}
	mem, err := mmapAnon(count * size)
	if err != nil {
		return nil, err
	}
	ringMem, err := mmapAnon(count * 16)
	if err != nil {
		_ = syscall.Munmap(mem)
		return nil, err
	}

	p := &bufPool{
		mem:   mem,
		ring:  ringMem,
		size:  size,
		mask:  uint16(count - 1),
		group: group,
	}
	reg := bufReg{
		ringAddr:    uint64(uintptr(unsafe.Pointer(&p.ring[0]))),
		ringEntries: uint32(count),
		bgid:        group,
	}
	_, _, errno := syscall.Syscall6(
		sysIoUringRegister,
		uintptr(r.fd),
		registerPbufRing,
		uintptr(unsafe.Pointer(&reg)),
		1,
		0,
		0,
	)
	if errno == syscall.EINVAL {
		// Workaround for Ubuntu 6.8.0-136+ kernel quirk (Launchpad #2162843).
		reg.resv[0] = 1
		_, _, errno = syscall.Syscall6(
			sysIoUringRegister,
			uintptr(r.fd),
			registerPbufRing,
			uintptr(unsafe.Pointer(&reg)),
			1,
			0,
			0,
		)
	}
	if errno != 0 {
		p.close()
		return nil, fmt.Errorf("register buffer ring: %w", errno)
	}
	for i := 0; i < count; i++ {
		p.give(uint16(i))
	}
	return p, nil
}

func (p *bufPool) close() {
	if p == nil {
		return
	}
	if p.ring != nil {
		_ = syscall.Munmap(p.ring)
		p.ring = nil
	}
	if p.mem != nil {
		_ = syscall.Munmap(p.mem)
		p.mem = nil
	}
}

func (p *bufPool) data(id uint16, n int) []byte {
	off := int(id) * p.size
	return p.mem[off : off+n]
}

// give returns buffer id to the kernel provided buffer ring.
func (p *bufPool) give(id uint16) {
	slot := unsafe.Pointer(&p.ring[int(p.tail&p.mask)*16])
	*(*uint64)(slot) = uint64(uintptr(unsafe.Pointer(&p.mem[int(id)*p.size])))
	*(*uint32)(unsafe.Add(slot, 8)) = uint32(p.size)
	*(*uint16)(unsafe.Add(slot, 12)) = id
	p.tail++
	// Release store on shared tail counter (bytes 14..15 of slot 0).
	*(*uint16)(unsafe.Pointer(&p.ring[14])) = p.tail
}
