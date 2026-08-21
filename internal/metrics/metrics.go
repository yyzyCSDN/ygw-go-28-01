// Package metrics collects lightweight execution counters and a duration
// histogram for operators to observe pipeline health.
package metrics

import (
	"sort"
	"sync"
	"time"
)

// Counter counts labeled events (successes, failures, retries).
type Counter struct {
	mu     sync.Mutex
	values map[string]int
}

// NewCounter creates an empty counter.
func NewCounter() *Counter {
	return &Counter{values: make(map[string]int)}
}

// Inc increments one label.
func (c *Counter) Inc(label string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[label]++
}

// Snapshot returns a copy of all counts.
func (c *Counter) Snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make(map[string]int, len(c.values))
	for key, value := range c.values {
		result[key] = value
	}
	return result
}

// Histogram buckets observed durations.
type Histogram struct {
	mu      sync.Mutex
	bounds  []time.Duration
	buckets []int
	total   int
}

// NewHistogram builds a histogram with the given bucket bounds.
func NewHistogram(bounds ...time.Duration) *Histogram {
	sort.Slice(bounds, func(i, j int) bool { return bounds[i] < bounds[j] })
	return &Histogram{bounds: bounds, buckets: make([]int, len(bounds)+1)}
}

// Observe records one duration into the matching bucket.
func (h *Histogram) Observe(duration time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.total++
	index := len(h.buckets) - 1
	for i, bound := range h.bounds {
		if duration < bound {
			index = i
			break
		}
	}
	h.buckets[index]++
}

// Snapshot returns the bucket counts keyed by upper bound.
func (h *Histogram) Snapshot() map[string]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	result := make(map[string]int, len(h.buckets))
	for i, count := range h.buckets {
		label := "inf"
		if i < len(h.bounds) {
			label = h.bounds[i].String()
		}
		result[label] = count
	}
	return result
}

// Total returns the number of observed durations.
func (h *Histogram) Total() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.total
}
