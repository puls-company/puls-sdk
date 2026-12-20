package gate

// Pulse is an allocation-free broadcast notification channel when nobody is
// waiting. The owner must serialize both Listen and Signal under the mutex
// protecting the guarded condition.
type Pulse chan struct{}

// Listen returns the current generation channel without consuming another
// waiter's wakeup, allocating lazily on demand.
func (p *Pulse) Listen() <-chan struct{} {
	if *p == nil {
		*p = make(chan struct{})
	}

	return *p
}

// Signal closes the current generation channel so all waiting listeners wake.
// Future waiters allocate the next generation lazily on demand.
func (p *Pulse) Signal() {
	if *p != nil {
		close(*p)
		*p = nil
	}
}
