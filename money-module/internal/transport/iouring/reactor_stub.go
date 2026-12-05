//go:build !linux

package iouring

import "fmt"

func newPlatformReactor(cfg Config, h Handler) (Reactor, error) {
	if cfg.Mode == "require" {
		return nil, fmt.Errorf("io_uring requires Linux")
	}
	return newNetReactor(cfg, h)
}
