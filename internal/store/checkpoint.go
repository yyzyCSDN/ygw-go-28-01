package store

import (
	"sort"

	"example.com/pipeliner/internal/model"
)

// Checkpoint is a point-in-time snapshot of every pipeline and job record.
type Checkpoint struct {
	Pipelines []model.Pipeline
	Jobs      []model.Job
}

// lastCheckpoint holds the most recent snapshot recorded by the service.
var lastCheckpoint Checkpoint

// RecordCheckpoint stores the current snapshot for crash recovery.
func (s *Store) RecordCheckpoint() Checkpoint {
	cp := s.Snapshot()
	lastCheckpoint = cp
	return cp
}

// LastCheckpoint returns the most recently recorded checkpoint.
func (s *Store) LastCheckpoint() Checkpoint {
	return lastCheckpoint
}

// Snapshot captures the current state without locking the store afterwards.
func (s *Store) Snapshot() Checkpoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := Checkpoint{
		Pipelines: make([]model.Pipeline, 0, len(s.pipelines)),
		Jobs:      make([]model.Job, 0, len(s.jobs)),
	}
	for _, id := range sortedKeys(s.pipelines) {
		cp.Pipelines = append(cp.Pipelines, s.pipelines[id])
	}
	for _, id := range sortedKeys(s.jobs) {
		cp.Jobs = append(cp.Jobs, s.jobs[id])
	}
	return cp
}

// Restore replaces the store contents with a checkpoint, simulating a reload
// from durable storage after a crash.
func (s *Store) Restore(cp Checkpoint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pipelines = make(map[string]model.Pipeline, len(cp.Pipelines))
	s.jobs = make(map[string]model.Job, len(cp.Jobs))
	s.byState = make(map[model.JobState]map[string]bool)
	for _, p := range cp.Pipelines {
		s.pipelines[p.ID] = p
	}
	for _, job := range cp.Jobs {
		s.jobs[job.ID] = job
		s.indexState(job)
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
