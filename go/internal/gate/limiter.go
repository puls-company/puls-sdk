// Package gate provides small, reusable concurrency coordination primitives:
// lock-free bounded admission limiters, allocation-free broadcast wake pulses,
// and type-safe object pools.
package gate

import (
	"context"
	"sync"
	"sync/atomic"
)

// Limiter bounds concurrent operations using a lock-free atomic fast path,
// falling back to a broadcast wait channel only when all slots are occupied.
type Limiter struct {
	used    atomic.Int64
	waiters atomic.Int64
	limit   int64
	mu      sync.Mutex
	wake    Pulse
}

// NewLimiter constructs a Limiter permitting at most limit concurrent holders.
// Non-positive limits clamp to 1.
func NewLimiter(limit int) *Limiter {
	if limit <= 0 {
		limit = 1
	}

	return &Limiter{limit: int64(limit)}
}

// Limit returns the maximum concurrent slots permitted by this limiter.
func (l *Limiter) Limit() int {
	return int(l.limit)
}

// Try claims one slot without blocking, returning false when saturated.
func (l *Limiter) Try() bool {
	for {
		cur := l.used.Load()
		if cur >= l.limit {
			return false
		}

		if l.used.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Acquire claims one slot via atomic CAS when available, or blocks until a slot
// opens or ctx is canceled.
func (l *Limiter) Acquire(ctx context.Context) error {
	for {
		if l.Try() {
			return nil
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		l.mu.Lock()
		if l.used.Load() < l.limit {
			l.mu.Unlock()
			continue
		}

		wake := l.wake.Listen()
		l.waiters.Add(1)
		l.mu.Unlock()

		select {
		case <-wake:
			l.waiters.Add(-1)

		case <-ctx.Done():
			l.waiters.Add(-1)

			return ctx.Err()
		}
	}
}

// Release frees one previously acquired slot and wakes blocked waiters when present.
func (l *Limiter) Release() {
	l.used.Add(-1)
	if l.waiters.Load() > 0 {
		l.mu.Lock()
		if l.waiters.Load() > 0 {
			l.wake.Signal()
		}

		l.mu.Unlock()
	}
}
