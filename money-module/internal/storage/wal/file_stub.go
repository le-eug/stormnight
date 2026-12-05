//go:build !linux

package wal

import (
	"fmt"
	"os"
)

func newPlatformFileWriter(f *os.File, mode string) (fileWriter, error) {
	if mode == "require" {
		return nil, fmt.Errorf("wal io_uring requires Linux")
	}
	return newPosixFileWriter(f), nil
}
