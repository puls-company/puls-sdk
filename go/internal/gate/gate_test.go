package gate

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLimiterClampsAndBoundsConcurrency(t *testing.T) {
	require.Equal(t, 1, NewLimiter(0).Limit())
	require.Equal(t, 1, NewLimiter(-5).Limit())

	lim := NewLimiter(2)
	require.Equal(t, 2, lim.Limit())
	require.True(t, lim.Try())
	require.True(t, lim.Try())
	require.False(t, lim.Try())

	// Acquire respects an already-canceled context when saturated.
	canceled, cancelNow := context.WithCancel(t.Context())
	cancelNow()
	require.ErrorIs(t, lim.Acquire(canceled), context.Canceled)

	// A blocked Acquire wakes once a holder releases a slot.
	acquired := make(chan error, 1)
	go func() {
		acquired <- lim.Acquire(t.Context())
	}()

	time.Sleep(10 * time.Millisecond)
	lim.Release()
	require.NoError(t, <-acquired)

	lim.Release()
	lim.Release()
	require.True(t, lim.Try())
	lim.Release()
}

func TestLimiterWaiterCancellation(t *testing.T) {
	lim := NewLimiter(1)
	require.True(t, lim.Try())
	defer lim.Release()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, lim.Acquire(ctx), context.DeadlineExceeded)
}

func TestPulseBroadcastsAndResets(t *testing.T) {
	var p Pulse
	// Signal with no listeners is a safe no-op.
	p.Signal()

	ch1 := p.Listen()
	ch2 := p.Listen()
	require.Equal(t, ch1, ch2)

	p.Signal()
	<-ch1
	<-ch2

	// Next Listen allocates a fresh open channel.
	ch3 := p.Listen()
	select {
	case <-ch3:
		t.Fatal("expected fresh pulse channel to remain open")

	default:
	}

	p.Signal()
	<-ch3
}

func TestPoolFactoryAndReuse(t *testing.T) {
	var created int
	var mu sync.Mutex
	pool := NewPool(
		func() *int {
			mu.Lock()
			created++
			v := created
			mu.Unlock()

			return &v
		},
	)

	first := pool.Get()
	require.NotNil(t, first)
	pool.Put(first)

	second := pool.Get()
	require.NotNil(t, second)
}
