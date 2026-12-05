package wal

import (
	"fmt"
	"os"
	"strings"
)

// fileWriter abstracts durable positional writes + sync on the WAL file.
// On Linux with io_uring permitted, this uses linked IORING_OP_WRITE + IORING_OP_FSYNC
// on a single-issuer ring; otherwise it falls back to os.File WriteAt + Sync.
type fileWriter interface {
	// WriteSyncAt writes data at offset and flushes it durably to disk.
	WriteSyncAt(offset int64, data []byte) error
	// WriteAt writes data at offset without syncing (caller must follow with Sync).
	WriteAt(offset int64, data []byte) error
	// Sync durably flushes file data and size metadata to disk.
	Sync() error
	// Truncate shrinks the file (used on startup to trim a torn crash tail).
	Truncate(size int64) error
	// EngineName returns "io_uring" or "posix-fallback".
	EngineName() string
	// Close releases kernel resources and closes the underlying file.
	Close() error
}

// posixFileWriter is the portable fallback writer used on non-Linux systems
// and on Linux when io_uring is disabled or blocked by seccomp.
type posixFileWriter struct {
	f *os.File
}

func newPosixFileWriter(f *os.File) *posixFileWriter {
	return &posixFileWriter{f: f}
}

func (p *posixFileWriter) EngineName() string { return "posix-fallback" }

func (p *posixFileWriter) WriteAt(offset int64, data []byte) error {
	for len(data) > 0 {
		n, err := p.f.WriteAt(data, offset)
		if err != nil {
			return fmt.Errorf("wal write at %d: %w", offset, err)
		}
		offset += int64(n)
		data = data[n:]
	}
	return nil
}

func (p *posixFileWriter) Sync() error {
	if err := p.f.Sync(); err != nil {
		return fmt.Errorf("wal sync: %w", err)
	}
	return nil
}

func (p *posixFileWriter) WriteSyncAt(offset int64, data []byte) error {
	if err := p.WriteAt(offset, data); err != nil {
		return err
	}
	return p.Sync()
}

func (p *posixFileWriter) Truncate(size int64) error {
	return p.f.Truncate(size)
}

func (p *posixFileWriter) Close() error {
	return p.f.Close()
}

func walIOMode() string {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("MM_WAL_IOURING")))
	if mode == "" {
		mode = strings.ToLower(strings.TrimSpace(os.Getenv("MM_IOURING")))
	}
	if mode == "" {
		return "auto"
	}
	return mode
}
