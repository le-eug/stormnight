package iouring

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// ConnID uniquely identifies a connection across rings and descriptor slot reuse.
type ConnID struct {
	Ring uint8
	Slot uint32
	Gen  uint16
}

// Handler receives transport callbacks sequentially on the reactor thread.
// Implementations must not perform blocking I/O inside any callback.
type Handler interface {
	OnAccept(id ConnID)
	OnData(id ConnID, data []byte)
	OnWriteReady(id ConnID)
	OnClose(id ConnID)
	OnWake()
}

// Config configures the io_uring reactor (and net fallback).
type Config struct {
	Addr         string
	Mode         string // "auto" (default), "require", or "off"
	Listeners    int    // SO_REUSEPORT sockets on Linux (default: 4)
	RecvBufCount int    // Provided buffer ring entries per ring, power of 2 (default: 4096)
	RecvBufSize  int    // Bytes per receive buffer (default: 4096)
	SendBufCount int    // Off-heap send slab count (default: 2048)
	SendBufSize  int    // Bytes per send slab (default: 65536)
	MinComplete  uint32 // Minimum completions to wake io_uring_enter (default: 1)
	WaitWindow   time.Duration
}

// DefaultConfig returns sensible defaults tuned for a 2 vCPU / 4 GB RAM VM.
func DefaultConfig(addr string) Config {
	return Config{
		Addr:         addr,
		Mode:         "auto",
		Listeners:    4,
		RecvBufCount: 8192,
		RecvBufSize:  4096,
		SendBufCount: 4096,
		SendBufSize:  65536,
		MinComplete:  1,
		WaitWindow:   0,
	}
}

// ConfigFromEnv populates Config from defaults and environment overrides:
//   - MM_IOURING: "auto" | "require" | "off"
//   - MM_URING_MIN_COMPLETE: positive integer (default 1)
//   - MM_URING_WAIT_US: wait window in microseconds when MinComplete > 1
func ConfigFromEnv(addr string) Config {
	cfg := DefaultConfig(addr)
	if mode := strings.ToLower(strings.TrimSpace(os.Getenv("MM_IOURING"))); mode != "" {
		cfg.Mode = mode
	}
	if v := strings.TrimSpace(os.Getenv("MM_URING_MIN_COMPLETE")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MinComplete = uint32(n)
		}
	}
	if v := strings.TrimSpace(os.Getenv("MM_URING_WAIT_US")); v != "" {
		if us, err := strconv.Atoi(v); err == nil && us >= 0 {
			cfg.WaitWindow = time.Duration(us) * time.Microsecond
		}
	}
	return cfg.normalized()
}

func (c Config) normalized() Config {
	if c.Mode == "" {
		c.Mode = "auto"
	}
	if c.Listeners <= 0 {
		c.Listeners = 4
	}
	if c.RecvBufCount <= 0 {
		c.RecvBufCount = 4096
	}
	// Ensure RecvBufCount is a power of two.
	if c.RecvBufCount&(c.RecvBufCount-1) != 0 {
		p := 1
		for p < c.RecvBufCount {
			p <<= 1
		}
		c.RecvBufCount = p
	}
	if c.RecvBufSize <= 0 {
		c.RecvBufSize = 4096
	}
	if c.SendBufCount <= 0 {
		c.SendBufCount = 2048
	}
	if c.SendBufSize <= 0 {
		c.SendBufSize = 65536
	}
	if c.MinComplete == 0 {
		c.MinComplete = 1
	}
	if c.MinComplete > 1 && c.WaitWindow == 0 {
		c.WaitWindow = 250 * time.Microsecond
	}
	return c
}

// Reactor drives network I/O and dispatches callbacks to a Handler.
type Reactor interface {
	// Write copies up to SendBufSize bytes and queues an asynchronous send for id.
	// Must only be called on the reactor thread (inside Handler callbacks).
	// Returns (0, false) if a send is already in flight, buffers are exhausted, or id is closed.
	Write(id ConnID, data []byte) (int, bool)
	// Close initiates graceful teardown of id. Must only be called on the reactor thread.
	Close(id ConnID)
	// Wake schedules an OnWake callback on the reactor thread. Safe to call from any goroutine.
	Wake()
	// Addr returns the local bound address.
	Addr() net.Addr
	// Serve runs the event loop until ctx is cancelled or a fatal error occurs.
	Serve(ctx context.Context) error
	// TransportName returns "io_uring" or "net-fallback".
	TransportName() string
}

// NewReactor creates the best available Reactor according to cfg.Mode and OS support.
func NewReactor(cfg Config, h Handler) (Reactor, error) {
	cfg = cfg.normalized()
	return newPlatformReactor(cfg, h)
}
