// Package limit provides a small concurrency limiter used to cap how many
// jobs a runner accepts at once.
package limit

import "sync"

// Limiter bounds the number of concurrent acquisitions.
type Limiter struct {
	mu     sync.Mutex
	limit  int
	active int
}

// New creates a limiter with the given concurrency cap.
func New(limit int) *Limiter {
	if limit < 1 {
		limit = 1
	}
	return &Limiter{limit: limit}
}

// Acquire reserves a slot if one is available.
func (l *Limiter) Acquire() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active >= l.limit {
		return false
	}
	l.active++
	return true
}

// Release frees a previously acquired slot.
func (l *Limiter) Release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active > 0 {
		l.active--
	}
}

// Available reports how many slots are free.
func (l *Limiter) Available() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit - l.active
}

// Limit returns the configured cap.
func (l *Limiter) Limit() int {
	return l.limit
}
