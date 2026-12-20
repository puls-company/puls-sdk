package gate

import "sync"

// Pool is a type-safe wrapper over sync.Pool for reusing heap allocations
// without repeated interface assertions at call sites.
type Pool[T any] struct {
	pool sync.Pool
}

// NewPool constructs a typed Pool backed by factory when the pool is empty.
func NewPool[T any](factory func() T) *Pool[T] {
	return &Pool[T]{
		pool: sync.Pool{
			New: func() any {
				return factory()
			},
		},
	}
}

// Get borrows a value from the pool or allocates one via the configured factory.
func (p *Pool[T]) Get() T {
	return p.pool.Get().(T)
}

// Put returns a value to the pool for subsequent reuse.
func (p *Pool[T]) Put(v T) {
	p.pool.Put(v)
}
