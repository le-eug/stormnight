package service

import (
	"context"
	"fmt"
	"time"
)

// DefaultTigerBeetleTimeout bounds every TigerBeetle round trip when the
// service is not configured with its own TbTimeout.
const DefaultTigerBeetleTimeout = 5 * time.Second

// callTigerBeetle runs fn with a deadline. The TigerBeetle Go client takes no
// context and waits indefinitely while the cluster is unreachable, which would
// otherwise pin RPC workers until the whole server stops responding.
//
// On timeout the call keeps running in the background and its outcome is
// unknown: a write may still commit. The returned error wraps the context
// error so callers can report DeadlineExceeded rather than a retry-safe code.
func callTigerBeetle[T any](
	ctx context.Context,
	timeout time.Duration,
	op string,
	fn func() (T, error),
) (T, error) {
	if timeout <= 0 {
		timeout = DefaultTigerBeetleTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1) // buffered so an abandoned call never blocks
	go func() {
		value, err := fn()
		done <- result{value: value, err: err}
	}()

	select {
	case r := <-done:
		return r.value, r.err
	case <-ctx.Done():
		var zero T
		return zero, fmt.Errorf("tigerbeetle %s: %w", op, ctx.Err())
	}
}
