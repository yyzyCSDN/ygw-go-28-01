// Package notify aggregates pipeline events into stage-level notifications for
// operators and integrations.
package notify

import (
	"sync"

	"example.com/pipeliner/internal/model"
)

// Listener receives a copy of every emitted event.
type Listener func(model.Event)

// Bus fans events out to registered listeners and keeps a stage summary.
type Bus struct {
	mu        sync.Mutex
	listeners []Listener
	byStage   map[string][]model.Event
}

// New creates an event bus.
func New() *Bus {
	return &Bus{byStage: make(map[string][]model.Event)}
}

// Subscribe registers a listener.
func (b *Bus) Subscribe(listener Listener) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listeners = append(b.listeners, listener)
}

// Publish delivers an event to every listener and records it per stage.
func (b *Bus) Publish(event model.Event) {
	b.mu.Lock()
	b.byStage[event.StageName] = append(b.byStage[event.StageName], event)
	listeners := append([]Listener(nil), b.listeners...)
	b.mu.Unlock()
	for _, listener := range listeners {
		listener(event)
	}
}

// StageSummary counts terminal events per stage.
func (b *Bus) StageSummary() map[string]map[model.EventType]int {
	b.mu.Lock()
	defer b.mu.Unlock()
	result := make(map[string]map[model.EventType]int)
	for stage, events := range b.byStage {
		counts := make(map[model.EventType]int)
		for _, event := range events {
			counts[event.Type]++
		}
		result[stage] = counts
	}
	return result
}

// SubscribeType registers a listener that only receives events of one type.
func (b *Bus) SubscribeType(kind model.EventType, listener Listener) {
	b.Subscribe(func(event model.Event) {
		if event.Type == kind {
			listener(event)
		}
	})
}
