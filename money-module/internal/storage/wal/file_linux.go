//go:build linux

package wal

import (
	"errors"
	"fmt"
	"log"
	"os"
	"runtime"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// Linux io_uring UAPI constants for durable file writes (Linux 6.1+ / Ubuntu 24.04).
const (
	sysIoUringSetup = 425
	sysIoUringEnter = 426

	setupCQSize       = 1 << 3
	setupSubmitAll    = 1 << 7
	setupSingleIssuer = 1 << 12
	setupDeferTaskrun = 1 << 13

	enterGetEvents = 1 << 0

	opFsync = 3
	opWrite = 23

	sqeIOLink     = 1 << 2
	fsyncDatasync = 1 << 0

	offSQRing = 0
	offSQEs   = 0x10000000

	walIOBufSize = 4 << 20 // 4 MiB off-heap write staging buffer
)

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

// uringFileWriter owns a dedicated single-issuer io_uring ring for WAL disk I/O.
// All WriteSyncAt / WriteAt / Sync calls MUST run on the same OS thread that
// created this writer (enforced by Store's dedicated locked writer goroutine).
type uringFileWriter struct {
	f      *os.File
	fileFD int32

	ringFD  int
	ringMem []byte
	sqeMem  []byte
	ioBuf   []byte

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

func newPlatformFileWriter(f *os.File, mode string) (fileWriter, error) {
	if mode == "off" {
		return newPosixFileWriter(f), nil
	}
	w, err := newURingFileWriter(f)
	if err == nil {
		return w, nil
	}
	if mode == "require" {
		return nil, fmt.Errorf("wal io_uring required but unavailable: %w", err)
	}
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOMEM) {
		log.Printf("wal io_uring unavailable (%v); falling back to posix file I/O", err)
		return newPosixFileWriter(f), nil
	}
	return nil, err
}

// newURingFileWriter initializes a single-issuer io_uring ring on the caller's
// current OS thread (caller must already have called runtime.LockOSThread).
func newURingFileWriter(f *os.File) (*uringFileWriter, error) {
	if unsafe.Sizeof(sqe{}) != 64 || unsafe.Sizeof(cqe{}) != 16 || unsafe.Sizeof(uringParams{}) != 120 {
		return nil, fmt.Errorf("wal io_uring struct layout mismatch")
	}

	p := uringParams{
		cqEntries: 64,
		flags:     setupCQSize | setupSubmitAll | setupSingleIssuer | setupDeferTaskrun,
	}
	fd, _, errno := syscall.Syscall(sysIoUringSetup, uintptr(32), uintptr(unsafe.Pointer(&p)), 0)
	if errno != 0 {
		return nil, fmt.Errorf("io_uring_setup: %w", errno)
	}

	w := &uringFileWriter{
		f:         f,
		fileFD:    int32(f.Fd()),
		ringFD:    int(fd),
		sqEntries: p.sqEntries,
	}

	sqSize := int(p.sqOff.arrayOrFlags) + int(p.sqEntries)*4
	cqSize := int(p.cqOff.droppedOrCqes) + int(p.cqEntries)*16
	ringMem, err := syscall.Mmap(
		w.ringFD, offSQRing, max(sqSize, cqSize),
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_SHARED|syscall.MAP_POPULATE,
	)
	if err != nil {
		_ = syscall.Close(w.ringFD)
		return nil, fmt.Errorf("mmap wal ring: %w", err)
	}
	w.ringMem = ringMem

	base := unsafe.Pointer(&ringMem[0])
	u32 := func(off uint32) *uint32 { return (*uint32)(unsafe.Add(base, off)) }
	w.sqHead, w.sqTail, w.sqMask = u32(p.sqOff.head), u32(p.sqOff.tail), *u32(p.sqOff.ringMask)
	w.cqHead, w.cqTail, w.cqMask = u32(p.cqOff.head), u32(p.cqOff.tail), *u32(p.cqOff.ringMask)
	w.cqes = unsafe.Slice((*cqe)(unsafe.Add(base, p.cqOff.droppedOrCqes)), p.cqEntries)

	sqArray := unsafe.Slice(u32(p.sqOff.arrayOrFlags), p.sqEntries)
	for i := range sqArray {
		sqArray[i] = uint32(i)
	}

	sqeMem, err := syscall.Mmap(
		w.ringFD, offSQEs, int(p.sqEntries)*64,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_SHARED|syscall.MAP_POPULATE,
	)
	if err != nil {
		_ = syscall.Munmap(w.ringMem)
		_ = syscall.Close(w.ringFD)
		return nil, fmt.Errorf("mmap wal sqes: %w", err)
	}
	w.sqeMem = sqeMem
	w.sqes = unsafe.Slice((*sqe)(unsafe.Pointer(&sqeMem[0])), p.sqEntries)

	ioBuf, err := syscall.Mmap(
		-1, 0, walIOBufSize,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON,
	)
	if err != nil {
		_ = syscall.Munmap(w.sqeMem)
		_ = syscall.Munmap(w.ringMem)
		_ = syscall.Close(w.ringFD)
		return nil, fmt.Errorf("mmap wal io buffer: %w", err)
	}
	w.ioBuf = ioBuf
	return w, nil
}

func (w *uringFileWriter) EngineName() string { return "io_uring" }

func (w *uringFileWriter) nextSQE() *sqe {
	e := &w.sqes[w.tail&w.sqMask]
	*e = sqe{}
	w.tail++
	return e
}

func (w *uringFileWriter) enterAndCollect(minComplete uint32) ([]cqe, error) {
	atomic.StoreUint32(w.sqTail, w.tail)
	toSubmit := w.tail - w.submitted
	for {
		n, _, errno := syscall.Syscall6(
			sysIoUringEnter,
			uintptr(w.ringFD),
			uintptr(toSubmit),
			uintptr(minComplete),
			enterGetEvents,
			0,
			0,
		)
		if errno == syscall.EINTR {
			toSubmit = w.tail - w.submitted
			continue
		}
		if errno != 0 {
			return nil, fmt.Errorf("wal io_uring_enter: %w", errno)
		}
		w.submitted += uint32(n)
		break
	}

	head := *w.cqHead
	tail := atomic.LoadUint32(w.cqTail)
	out := make([]cqe, 0, int(tail-head))
	for ; head != tail; head++ {
		out = append(out, w.cqes[head&w.cqMask])
	}
	atomic.StoreUint32(w.cqHead, head)
	return out, nil
}

// WriteSyncAt executes a linked IORING_OP_WRITE + IORING_OP_FSYNC (DATASYNC)
// in a single io_uring_enter syscall for payloads fitting in walIOBufSize.
func (w *uringFileWriter) WriteSyncAt(offset int64, data []byte) error {
	if len(data) == 0 {
		return w.Sync()
	}
	for len(data) > 0 {
		chunk := data
		isLast := true
		if len(chunk) > walIOBufSize {
			chunk = data[:walIOBufSize]
			isLast = false
		}
		copy(w.ioBuf, chunk)

		if !isLast {
			written, err := w.submitWrite(offset, len(chunk))
			if err != nil {
				return err
			}
			offset += int64(written)
			data = data[written:]
			continue
		}

		// Final chunk: link OP_WRITE -> OP_FSYNC so both run in one syscall.
		e1 := w.nextSQE()
		e1.opcode = opWrite
		e1.flags = sqeIOLink
		e1.fd = w.fileFD
		e1.off = uint64(offset)
		e1.addr = uint64(uintptr(unsafe.Pointer(&w.ioBuf[0])))
		e1.len = uint32(len(chunk))
		e1.userData = 1

		e2 := w.nextSQE()
		e2.opcode = opFsync
		e2.fd = w.fileFD
		e2.opFlags = fsyncDatasync
		e2.userData = 2

		cqes, err := w.enterAndCollect(2)
		if err != nil {
			return err
		}
		var writeRes, fsyncRes int32
		for _, c := range cqes {
			if c.userData == 1 {
				writeRes = c.res
			} else if c.userData == 2 {
				fsyncRes = c.res
			}
		}
		if writeRes < 0 {
			return fmt.Errorf("wal io_uring write: %w", syscall.Errno(-writeRes))
		}
		if int(writeRes) < len(chunk) {
			// Rare short write: advance and retry remaining bytes + fsync.
			offset += int64(writeRes)
			data = data[writeRes:]
			continue
		}
		if fsyncRes < 0 {
			return fmt.Errorf("wal io_uring fsync: %w", syscall.Errno(-fsyncRes))
		}
		runtime.KeepAlive(w.f)
		return nil
	}
	return nil
}

func (w *uringFileWriter) WriteAt(offset int64, data []byte) error {
	for len(data) > 0 {
		chunk := data
		if len(chunk) > walIOBufSize {
			chunk = data[:walIOBufSize]
		}
		copy(w.ioBuf, chunk)
		written, err := w.submitWrite(offset, len(chunk))
		if err != nil {
			return err
		}
		offset += int64(written)
		data = data[written:]
	}
	return nil
}

func (w *uringFileWriter) submitWrite(offset int64, n int) (int, error) {
	e := w.nextSQE()
	e.opcode = opWrite
	e.fd = w.fileFD
	e.off = uint64(offset)
	e.addr = uint64(uintptr(unsafe.Pointer(&w.ioBuf[0])))
	e.len = uint32(n)
	e.userData = 1

	cqes, err := w.enterAndCollect(1)
	if err != nil {
		return 0, err
	}
	if len(cqes) == 0 || cqes[0].res < 0 {
		if len(cqes) > 0 {
			return 0, fmt.Errorf("wal io_uring write: %w", syscall.Errno(-cqes[0].res))
		}
		return 0, fmt.Errorf("wal io_uring write: empty completion")
	}
	runtime.KeepAlive(w.f)
	return int(cqes[0].res), nil
}

func (w *uringFileWriter) Sync() error {
	e := w.nextSQE()
	e.opcode = opFsync
	e.fd = w.fileFD
	e.opFlags = fsyncDatasync
	e.userData = 2

	cqes, err := w.enterAndCollect(1)
	if err != nil {
		return err
	}
	if len(cqes) > 0 && cqes[0].res < 0 {
		return fmt.Errorf("wal io_uring fsync: %w", syscall.Errno(-cqes[0].res))
	}
	runtime.KeepAlive(w.f)
	return nil
}

func (w *uringFileWriter) Truncate(size int64) error {
	return w.f.Truncate(size)
}

func (w *uringFileWriter) Close() error {
	if w.ioBuf != nil {
		_ = syscall.Munmap(w.ioBuf)
		w.ioBuf = nil
	}
	if w.sqeMem != nil {
		_ = syscall.Munmap(w.sqeMem)
		w.sqeMem = nil
	}
	if w.ringMem != nil {
		_ = syscall.Munmap(w.ringMem)
		w.ringMem = nil
	}
	if w.ringFD >= 0 {
		_ = syscall.Close(w.ringFD)
		w.ringFD = -1
	}
	return w.f.Close()
}
