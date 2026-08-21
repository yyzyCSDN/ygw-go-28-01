// Package history archives finished pipelines so operators can audit past
// runs without keeping them in the live store.
package history

import (
	"sync"

	"example.com/pipeliner/internal/model"
)

// Archive keeps a bounded list of finished pipelines.
type Archive struct {
	mu      sync.Mutex
	entries map[string]model.Pipeline
	order   []string
}

// New creates an empty archive.
func New() *Archive {
	return &Archive{entries: make(map[string]model.Pipeline)}
}

// Archive stores a finished pipeline once.
func (a *Archive) Archive(p model.Pipeline) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.entries[p.ID]; exists {
		return
	}
	a.entries[p.ID] = p
	a.order = append(a.order, p.ID)
}

// List returns the archived pipelines in completion order.
func (a *Archive) List() []model.Pipeline {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make([]model.Pipeline, 0, len(a.order))
	for _, id := range a.order {
		result = append(result, a.entries[id])
	}
	return result
}

// Prune drops the oldest entries until at most keep remain and returns the
// number of removed pipelines.
func (a *Archive) Prune(keep int) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	if keep < 0 {
		keep = 0
	}
	removed := 0
	for len(a.order) > keep {
		id := a.order[0]
		a.order = a.order[1:]
		delete(a.entries, id)
		removed++
	}
	return removed
}

// Count returns the number of archived pipelines.
func (a *Archive) Count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.order)
}
